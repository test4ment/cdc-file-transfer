// Copyright 2022 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "cdc_rsync/cdc_rsync_client.h"

#include <atomic>

#include "absl/strings/str_format.h"
#include "absl/strings/str_split.h"
#include "cdc_rsync/base/cdc_interface.h"
#include "cdc_rsync/base/message_pump.h"
#include "cdc_rsync/base/server_exit_code.h"
#include "cdc_rsync/client_file_info.h"
#include "cdc_rsync/file_finder_and_sender.h"
#include "cdc_rsync/parallel_file_opener.h"
#include "cdc_rsync/progress_tracker.h"
#include "cdc_rsync/protos/messages.pb.h"
#include "cdc_rsync/server_arch.h"
#include "cdc_rsync/zstd_stream.h"
#include "cdc_rsync_server/file_diff_generator.h"
#include "cdc_rsync_server/file_finder.h"
#include "cdc_rsync_server/unzstd_stream.h"
#include "common/client_socket.h"
#include "common/gamelet_component.h"
#include "common/log.h"
#include "common/path.h"
#include "common/process.h"
#include "common/remote_util.h"
#include "common/server_socket.h"
#include "common/status.h"
#include "common/status_macros.h"
#include "common/stopwatch.h"
#include "common/threadpool.h"
#include "common/util.h"

namespace cdc_ft {
namespace {

// Bash exit code if binary could not be run, e.g. permission denied.
constexpr int kExitCodeCouldNotExecute = 126;

// Bash exit code if binary was not found.
constexpr int kExitCodeNotFound = 127;

constexpr size_t kNumFinalizerThreads = 8;
constexpr size_t kMaxQueueSize = 16;
constexpr char kIntermediatePathSuffix[] = ".__cdc_rsync_temp__";

uint16_t kExecutableBits =
    path::MODE_IXUSR | path::MODE_IXGRP | path::MODE_IXOTH;

// Background task for pull mode that patches a local file and finalizes it.
class PullPatchTask : public Task {
 public:
  PullPatchTask(const std::string& base_filepath,
                const std::string& target_filepath, const ChangedFileInfo& file,
                CdcInterface* cdc, ProgressTracker* progress,
                std::atomic<bool>* abort_patching)
      : base_filepath_(base_filepath),
        target_filepath_(target_filepath),
        file_(file),
        cdc_(cdc),
        progress_(progress),
        abort_patching_(abort_patching),
        need_intermediate_file_(target_filepath_ == base_filepath_),
        patched_filepath_(target_filepath_ == base_filepath_
                              ? base_filepath_ + kIntermediatePathSuffix
                              : target_filepath_) {}

  ~PullPatchTask() override {
    if (patched_fp_) {
      fclose(patched_fp_);
      patched_fp_ = nullptr;
    }
  }

  PullPatchTask(const PullPatchTask&) = delete;
  PullPatchTask& operator=(const PullPatchTask&) = delete;

  const ChangedFileInfo& File() const { return file_; }
  const absl::Status& Status() const { return status_; }

  void ThreadRun(IsCancelledPredicate /*is_cancelled*/) override {
    switch (state_) {
      case State::kPatching:
        Patch();
        state_ = State::kFinalizing;
        break;
      case State::kFinalizing:
        Finalize();
        state_ = State::kDone;
        break;
      default:
        assert(!"Invalid state");
    }
  }

 private:
  void Patch() {
    if (abort_patching_->load(std::memory_order_acquire)) {
      status_ = absl::CancelledError("Previous patch task failed");
      return;
    }
    progress_->StartSync(file_.filepath, file_.client_size, file_.server_size);
    absl::StatusOr<FILE*> patched_fp = path::OpenFile(patched_filepath_, "wb");
    if (!patched_fp.ok()) {
      status_ = patched_fp.status();
      abort_patching_->store(true, std::memory_order_release);
      progress_->Finish();
      return;
    }
    patched_fp_ = *patched_fp;
    status_ =
        cdc_->ReceiveDiffAndPatch(base_filepath_, patched_fp_, &is_executable_);
    if (status_.ok()) {
      progress_->ReportSyncProgress(file_.client_size, file_.server_size);
    } else {
      abort_patching_->store(true, std::memory_order_release);
    }
    progress_->Finish();
  }

  void Finalize() {
    if (patched_fp_) {
      fclose(patched_fp_);
      patched_fp_ = nullptr;
    }
    if (!status_.ok()) {
      return;
    }

    uint16_t mode_or_bits = is_executable_ ? kExecutableBits : 0;

    path::Stats stats;
    status_ = path::GetStats(base_filepath_, &stats);
    if (!status_.ok()) {
      status_ =
          WrapStatus(status_, "GetStats() failed for '%s'", base_filepath_);
      return;
    }

    if (need_intermediate_file_) {
      status_ = path::ReplaceFile(target_filepath_, patched_filepath_);
      if (!status_.ok()) {
        status_ = WrapStatus(status_, "ReplaceFile() for '%s' by '%s' failed",
                             base_filepath_, patched_filepath_);
        return;
      }
    } else {
      mode_or_bits |= path::Mode::MODE_IWUSR;
    }

    status_ = path::SetFileTime(target_filepath_, file_.client_modified_time);
    if (!status_.ok()) {
      return;
    }

    status_ = path::ChangeMode(target_filepath_, stats.mode | mode_or_bits);
    if (!status_.ok()) {
      status_ =
          WrapStatus(status_, "ChangeMode() failed for '%s'", base_filepath_);
      return;
    }
  }

  const std::string base_filepath_;
  const std::string target_filepath_;
  const ChangedFileInfo file_;
  CdcInterface* const cdc_;
  ProgressTracker* const progress_;
  std::atomic<bool>* const abort_patching_;
  const bool need_intermediate_file_ = false;
  const std::string patched_filepath_;

  FILE* patched_fp_ = nullptr;
  bool is_executable_ = false;
  absl::Status status_;

  enum class State { kPatching, kFinalizing, kDone };
  State state_ = State::kPatching;
};

// Background task for pull mode that closes a copied local file and sets mtime.
class PullFinalizeCopiedFileTask : public Task {
 public:
  PullFinalizeCopiedFileTask(FILE* fp, FileInfo file, std::string filepath,
                             bool is_executable, absl::Status status)
      : fp_(fp),
        file_(std::move(file)),
        filepath_(std::move(filepath)),
        is_executable_(is_executable),
        status_(status) {}
  ~PullFinalizeCopiedFileTask() override {
    if (fp_) {
      fclose(fp_);
      fp_ = nullptr;
    }
  }

  PullFinalizeCopiedFileTask(const PullFinalizeCopiedFileTask&) = delete;
  PullFinalizeCopiedFileTask& operator=(const PullFinalizeCopiedFileTask&) =
      delete;

  const absl::Status& Status() const { return status_; }

  void ThreadRun(IsCancelledPredicate /*is_cancelled*/) override {
    assert(fp_);
    fclose(fp_);
    fp_ = nullptr;

    if (!status_.ok()) {
      status_ = WrapStatus(status_, "Failed to write file %s", filepath_);
      return;
    }

    status_ = path::SetFileTime(filepath_, file_.modified_time);
    if (!status_.ok()) {
      status_ =
          WrapStatus(status_, "Failed to set file mod time for %s", filepath_);
      return;
    }

    if (is_executable_) {
      path::Stats stats;
      absl::Status mode_status = path::GetStats(filepath_, &stats);
      if (mode_status.ok()) {
        mode_status = path::ChangeMode(filepath_, stats.mode | kExecutableBits);
      }
      if (!mode_status.ok()) {
        LOG_WARNING("Failed to set executable bit on '%s': %s", filepath_,
                    mode_status.ToString());
      }
    }
  }

 private:
  FILE* fp_ = nullptr;
  const FileInfo file_;
  const std::string filepath_;
  const bool is_executable_;
  absl::Status status_;
};

SetOptionsRequest::FilterRule::Type ToProtoType(PathFilter::Rule::Type type) {
  switch (type) {
    case PathFilter::Rule::Type::kInclude:
      return SetOptionsRequest::FilterRule::TYPE_INCLUDE;
    case PathFilter::Rule::Type::kExclude:
      return SetOptionsRequest::FilterRule::TYPE_EXCLUDE;
  }
  assert(false);
  return SetOptionsRequest::FilterRule::TYPE_INCLUDE;
}

// Translates a server process exit code and stderr into a status.
absl::Status GetServerExitStatus(int exit_code, const std::string& error_msg) {
  auto se_code = static_cast<ServerExitCode>(exit_code);
  switch (se_code) {
    case kServerExitCodeGenericStartup:
      if (!error_msg.empty()) {
        return MakeStatus("Server returned error during startup: %s",
                          error_msg);
      }
      return MakeStatus(
          "Server exited with an unspecified error during startup");

    case kServerExitCodeOutOfDate:
      return MakeStatus(
          "Server exited since instance components are out of date");

    case kServerExitCodeGeneric:
      if (!error_msg.empty()) {
        return MakeStatus("Server returned error: %s", error_msg);
      }
      return MakeStatus("Server exited with an unspecified error");

    case kServerExitCodeAddressInUse:
      return SetTag(MakeStatus("Server failed to connect"), Tag::kAddressInUse);
  }

  // Could potentially happen if the server exits due to another reason,
  // e.g. some ssh.exe error (remember that the server process is actually
  // an ssh process).
  return MakeStatus("Server exited with code %i", exit_code);
}

}  // namespace

CdcRsyncClient::CdcRsyncClient(const Options& options,
                               std::vector<std::string> sources,
                               std::string user_host, std::string destination)
    : options_(options),
      sources_(std::move(sources)),
      destination_(std::move(destination)),
      printer_(options.quiet, Util::IsTTY() && !options.json),
      progress_(&printer_, options.verbosity, options.json) {
  // If there is no |user_host|, we sync files locally!
  if (!user_host.empty()) {
    remote_util_ =
        std::make_unique<RemoteUtil>(std::move(user_host), options.verbosity,
                                     options.quiet, &process_factory_,
                                     /*forward_output_to_log=*/false);
    if (!options_.ssh_command.empty()) {
      remote_util_->SetSshCommand(options_.ssh_command);
    }
    if (!options_.sftp_command.empty()) {
      remote_util_->SetSftpCommand(options_.sftp_command);
    }
  }
}

CdcRsyncClient::~CdcRsyncClient() {
  message_pump_.StopMessagePump();
  socket_.Disconnect();
  // Stop child processes before destroying members accessed by their
  // stdout/stderr background callbacks (server_output_, server_error_, etc.).
  server_process_.reset();
  port_forwarding_process_.reset();
}

absl::Status CdcRsyncClient::Run() {
  // For local syncs, cdc_rsync_server runs on this machine. For remote syncs,
  // guess the architecture of the remote device from the remote path (the
  // destination in push mode, or the remote source in pull mode).
  const std::string& remote_path_hint =
      !options_.pull                ? destination_
      : !options_.sources_dir.empty() ? options_.sources_dir
      : !sources_.empty()           ? sources_[0]
                                    : destination_;
  ServerArch server_arch =
      IsRemoteConnection() ? ServerArch::GuessFromDestination(remote_path_hint)
                           : ServerArch::DetectFromLocalDevice();

  // Start the server process.
  absl::Status status = StartServer(server_arch);
  if ((HasTag(status, Tag::kDeployServer) || absl::IsNotFound(status)) &&
      server_arch.IsGuess() && server_exit_code_ != kServerExitCodeOutOfDate) {
    // Server couldn't be run, e.g. not found (locally or remotely) or failed to
    // start. Check whether we guessed the arch type wrong and try again.
    // Note that in case of a local sync, or if the server actively reported
    // that it's out-dated, there's no need to detect the arch.
    LOG_DEBUG(
        "Failed to start server, retrying after detecting remote arch: %s",
        status.ToString());
    const ArchType old_type = server_arch.GetType();
    ASSIGN_OR_RETURN(server_arch,
                     ServerArch::DetectFromRemoteDevice(remote_util_.get()));
    if (server_arch.GetType() != old_type) {
      LOG_DEBUG("Guessed server arch type wrong, guessed %s, actual %s.",
                GetArchTypeStr(old_type), server_arch.GetTypeStr());
      status = StartServer(server_arch);
    }
  }

  if (HasTag(status, Tag::kDeployServer)) {
    // Gamelet components are not deployed or out-dated. Deploy and retry.
    status = DeployServer(server_arch);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to deploy server");
    }

    status = StartServer(server_arch);
  }
  if (!status.ok()) {
    return WrapStatus(status, "Failed to start server");
  }

  // Tag::kSocketEof most likely means that the server had an error exited. In
  // that case, try to shut it down properly to get more info from the error
  // message.
  status = Sync();
  if (!status.ok() && !HasTag(status, Tag::kSocketEof)) {
    return WrapStatus(status, "Failed to sync files");
  }

  absl::Status stop_status = StopServer();
  if (!stop_status.ok()) {
    return WrapStatus(stop_status, "Failed to stop server");
  }

  // If the server doesn't send any error information, return the sync status.
  if (server_error_.empty() && HasTag(status, Tag::kSocketEof)) {
    return status;
  }

  // Check exit code and stderr.
  if (server_exit_code_ != 0) {
    status = GetServerExitStatus(server_exit_code_, server_error_);
  }

  return status;
}

absl::Status CdcRsyncClient::StartServer(const ServerArch& arch) {
  assert(!server_process_);

  // Reset state from any previous attempt (e.g. wrong arch guess or redeploy).
  server_output_.clear();
  server_error_.clear();
  server_exit_code_ = 0;
  server_listen_port_ = 0;
  is_server_stdout_error_ = false;
  is_server_stderr_error_ = false;

  // Components are expected to reside in the same dir as the executable.
  std::string component_dir;
  absl::Status status = path::GetExeDir(&component_dir);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to get the executable directory");
  }

  std::vector<GameletComponent> components;
  status = GameletComponent::Get(
      {path::Join(component_dir, arch.CdcServerFilename())}, &components);
  if (!status.ok()) {
    return absl::NotFoundError(absl::StrFormat(
        "Required instance component not found. Make sure the file "
        "%s resides in the same folder as %s.",
        arch.CdcServerFilename(), ServerArch::CdcRsyncFilename()));
  }
  std::string component_args = GameletComponent::ToCommandLineArgs(components);

  ProcessStartInfo start_info;
  start_info.name = "cdc_rsync_server";

  if (IsRemoteConnection()) {
    // Run cdc_rsync_server on the remote instance.
    std::string remote_command =
        arch.GetStartServerCommand(kExitCodeNotFound, component_args);
    assert(remote_util_);
    start_info = remote_util_->BuildProcessStartInfoForSsh(remote_command,
                                                           arch.GetType());
  } else {
    // Run cdc_rsync_server locally.
    std::string exe_dir;
    RETURN_IF_ERROR(path::GetExeDir(&exe_dir), "Failed to get exe directory");

    std::string server_path = path::Join(exe_dir, arch.CdcServerFilename());
    start_info.command = absl::StrFormat(
        "%s %s", RemoteUtil::QuoteForLocalShell(server_path), component_args);
  }

  // Capture stdout and stderr so we can parse the server port and error
  // messages (Linux SSH -tt merges stderr into stdout; Windows SSH -T and local
  // syncs emit stderr separately).
  start_info.stdout_handler = [this](const char* data, size_t /*data_size*/) {
    return HandleServerOutput(data);
  };
  start_info.stderr_handler = [this](const char* data, size_t /*data_size*/) {
    return HandleServerError(data);
  };

  std::unique_ptr<Process> srv_process = process_factory_.Create(start_info);
  status = srv_process->Start();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to start cdc_rsync_server process");
  }

  // Wait until the server process is listening.
  Stopwatch timeout_timer;
  bool is_timeout = false;
  auto detect_listening_or_timeout = [port = &server_listen_port_,
                                      timeout = options_.connection_timeout_sec,
                                      &timeout_timer, &is_timeout]() -> bool {
    is_timeout = timeout_timer.ElapsedSeconds() > timeout;
    return *port != 0 || is_timeout;
  };
  status = srv_process->RunUntil(detect_listening_or_timeout);
  if (!status.ok()) {
    // Some internal process error. Note that this does NOT mean that
    // cdc_rsync_server does not exist. In that case, the ssh process exits with
    // code kExitCodeNotFound.
    return status;
  }
  if (is_timeout) {
    return SetTag(absl::DeadlineExceededError("Timeout while starting server"),
                  Tag::kConnectionTimeout);
  }

  if (srv_process->HasExited()) {
    // Don't re-deploy for code > kServerExitCodeOutOfDate, which means that the
    // out-of-date check already passed on the server.
    server_exit_code_ = srv_process->ExitCode();
    if (server_exit_code_ > kServerExitCodeOutOfDate &&
        server_exit_code_ <= kServerExitCodeMax) {
      return GetServerExitStatus(server_exit_code_, server_error_);
    }

    // Don't re-deploy if we're not copying to a remote device. We can start
    // cdc_rsync_server from the original location directly.
    if (!IsRemoteConnection()) {
      return GetServerExitStatus(server_exit_code_, server_error_);
    }

    // Server exited before it started listening, most likely because of
    // outdated components (code kServerExitCodeOutOfDate) or because the server
    // wasn't deployed at all yet (code kExitCodeNotFound). Instruct caller
    // to re-deploy.
    return SetTag(MakeStatus("Redeploy server"), Tag::kDeployServer);
  }

  // Start up sockets.
  RETURN_IF_ERROR(Socket::Initialize(), "Failed to initialize sockets");
  socket_finalizer_ = std::make_unique<SocketFinalizer>();

  // Now that we know which port the server is using, set up port forwarding.
  std::unique_ptr<Process> fwd_process;
  int local_port = server_listen_port_;
  if (IsRemoteConnection()) {
    ASSIGN_OR_RETURN(local_port, ServerSocket::FindAvailablePort());
    ProcessStartInfo start_info =
        remote_util_->BuildProcessStartInfoForSshPortForward(
            local_port, server_listen_port_, /*reverse=*/false);
    start_info.forward_output_to_log = true;
    fwd_process = process_factory_.Create(start_info);
    RETURN_IF_ERROR(fwd_process->Start(),
                    "Failed to start port forwarding process");
  }

  // Connect to the server (directly for local syncs, or through SSH port
  // forwarding for remote syncs).
  RETURN_IF_ERROR(socket_.Connect(
      local_port, absl::Seconds(options_.connection_timeout_sec)));

  server_process_ = std::move(srv_process);
  port_forwarding_process_ = std::move(fwd_process);
  message_pump_.StartMessagePump();
  return absl::OkStatus();
}

absl::Status CdcRsyncClient::StopServer() {
  assert(server_process_);

  // Close socket.
  absl::Status status = socket_.ShutdownSendingEnd();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to shut down socket sending end");
  }

  status = server_process_->RunUntilExit();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to stop cdc_rsync_server process");
  }

  server_exit_code_ = server_process_->ExitCode();
  server_process_.reset();
  port_forwarding_process_.reset();
  return absl::OkStatus();
}

absl::Status CdcRsyncClient::HandleServerOutput(const char* data) {
  return HandleServerStream(data, /*is_stderr=*/false);
}

absl::Status CdcRsyncClient::HandleServerError(const char* data) {
  return HandleServerStream(data, /*is_stderr=*/true);
}

absl::Status CdcRsyncClient::HandleServerStream(const char* data,
                                                bool is_stderr) {
  // Note: This is called from a background thread!

  // Handle server error messages. On Linux SSH (-tt), server stderr is merged
  // into stdout; on Windows SSH (-T) and local syncs, it arrives on stderr.
  // We use a marker char for the start/end of the error message:
  //   This is output \x1e This is stderr \x1e This is output again
  bool& is_server_error =
      is_stderr ? is_server_stderr_error_ : is_server_stdout_error_;
  std::string output_data_storage;
  const char* output_data = data;
  if (is_server_error || strchr(data, kServerErrorMarker)) {
    // Only run this expensive code if necessary.
    std::vector<std::string> parts =
        absl::StrSplit(data, absl::ByChar(kServerErrorMarker));
    for (size_t n = 0; n < parts.size(); ++n) {
      if (is_server_error) {
        server_error_.append(parts[n]);
      } else {
        output_data_storage.append(parts[n]);
      }
      if (n + 1 < parts.size()) {
        is_server_error = !is_server_error;
      }
    }
    output_data = output_data_storage.c_str();
  }

  if (is_stderr) {
    if (!options_.quiet && output_data[0] != '\0') {
      fprintf(stderr, "%s", output_data);
      fflush(stderr);
    }
    return absl::OkStatus();
  }

  if (output_data[0] != '\0') {
    printer_.Print(output_data, false, Util::GetConsoleWidth());
  }
  if (server_listen_port_ == 0) {
    server_output_.append(output_data);

    // Parse port from "Port <n>: Server is listening".
    size_t listening_pos = server_output_.find("Server is listening");
    if (listening_pos != std::string::npos) {
      // Search backwards until we find "Port ".
      constexpr char port_key[] = "Port ";
      size_t port_pos = server_output_.rfind(port_key, listening_pos);
      if (port_pos == std::string::npos) {
        return MakeStatus("Failed to find 'Port' marker in server output '%s'",
                          server_output_);
      }
      assert(listening_pos > port_pos);
      server_listen_port_ = atoi(
          server_output_
              .substr(port_pos + strlen(port_key), listening_pos - port_pos)
              .c_str());
      if (server_listen_port_ == 0) {
        return MakeStatus("Failed to parse port from server output '%s'",
                          server_output_);
      }
    }
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::Sync() {
  absl::Status status = SendOptions();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send options to server");
  }

  if (options_.pull) {
    return PullSync();
  }

  status = FindAndSendAllSourceFiles();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to find and send all source files");
  }

  status = ReceiveFileStats();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive file stats");
  }

  if (options_.delete_) {
    status = ReceiveDeletedFiles();
    if (!status.ok()) {
      return WrapStatus(status, "Failed to receive paths of deleted files");
    }
  }

  status = ReceiveFileIndices("missing", &missing_file_indices_);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive missing file indices");
  }
  status = SendMissingFiles();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send missing files");
  }

  status = ReceiveFileIndices("changed", &changed_file_indices_);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive changed file indices");
  }

  status = ReceiveSignaturesAndSendDelta();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive signatures and send delta");
  }

  // Set sync point for shutdown (waits for the server to finish).
  ShutdownRequest shutdown_request;
  status = message_pump_.SendMessage(PacketType::kShutdown, shutdown_request);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send shutdown request");
  }

  ShutdownResponse response;
  status = message_pump_.ReceiveMessage(PacketType::kShutdown, &response);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive shutdown response");
  }

  return status;
}

absl::Status CdcRsyncClient::DeployServer(const ServerArch& arch) {
  assert(!server_process_);
  assert(remote_util_);
  assert(IsRemoteConnection());

  std::string exe_dir;
  absl::Status status = path::GetExeDir(&exe_dir);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to get exe directory");
  }

  std::string deploy_msg;
  if (server_exit_code_ == kExitCodeNotFound) {
    deploy_msg = "Server not deployed. Deploying...";
  } else if (server_exit_code_ == kExitCodeCouldNotExecute) {
    deploy_msg = "Server failed to start. Redeploying...";
  } else if (server_exit_code_ == kServerExitCodeOutOfDate) {
    deploy_msg = "Server outdated. Redeploying...";
  } else {
    deploy_msg = "Deploying server...";
  }
  printer_.Print(deploy_msg, true, Util::GetConsoleWidth());

  // sftp cdc_rsync_server to the target.
  std::string commands = arch.GetDeploySftpCommands();
  RETURN_IF_ERROR(remote_util_->Sftp(commands, exe_dir, /*compress=*/false),
                  "Failed to deploy cdc_rsync_server");

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::SendOptions() {
  LOG_INFO("Sending options");

  SetOptionsRequest request;
  request.set_destination(destination_);
  request.set_delete_(options_.delete_);
  request.set_recursive(options_.recursive);
  request.set_verbosity(options_.verbosity);
  request.set_whole_file(options_.whole_file);
  request.set_compress(options_.compress);
  request.set_relative(options_.relative);

  for (const PathFilter::Rule& rule : options_.filter.GetRules()) {
    SetOptionsRequest::FilterRule* filter_rule = request.add_filter_rules();
    filter_rule->set_type(ToProtoType(rule.type));
    filter_rule->set_pattern(rule.pattern);
  }

  request.set_checksum(options_.checksum);
  request.set_dry_run(options_.dry_run);
  request.set_existing(options_.existing);
  request.set_pull(options_.pull);
  if (!options_.copy_dest.empty()) {
    request.set_copy_dest(options_.copy_dest);
  }
  if (options_.pull) {
    request.set_compress_level(options_.compress_level);
    if (!options_.sources_dir.empty()) {
      request.set_sources_dir(options_.sources_dir);
    }
    for (const std::string& source : sources_) {
      request.add_sources(source);
    }
  }

  absl::Status status =
      message_pump_.SendMessage(PacketType::kSetOptions, request);
  if (!status.ok()) {
    return WrapStatus(status, "SendDestination() failed");
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::FindAndSendAllSourceFiles() {
  LOG_INFO("Finding and sending all sources files");

  Stopwatch stopwatch;

  FileFinderAndSender file_finder(&options_.filter, &message_pump_, &progress_,
                                  options_.sources_dir, options_.recursive,
                                  options_.relative);

  progress_.StartFindFiles();
  for (const std::string& source : sources_) {
    absl::Status status = file_finder.FindAndSendFiles(source);
    if (!status.ok()) {
      return status;
    }
  }
  progress_.Finish();

  RETURN_IF_ERROR(file_finder.Flush(), "Failed to flush file finder");
  file_finder.ReleaseFiles(&files_);

  LOG_INFO("Found and sent %u source files in %0.3f seconds", files_.size(),
           stopwatch.ElapsedSeconds());

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::ReceiveFileStats() {
  LOG_INFO("Receiving file stats");

  SendFileStatsResponse response;
  absl::Status status =
      message_pump_.ReceiveMessage(PacketType::kSendFileStats, &response);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive SendFileStatsResponse");
  }

  progress_.ReportFileStats(
      response.num_missing_files(), response.num_extraneous_files(),
      response.num_matching_files(), response.num_changed_files(),
      response.total_missing_bytes(), response.total_changed_client_bytes(),
      response.total_changed_server_bytes(), response.num_missing_dirs(),
      response.num_extraneous_dirs(), response.num_matching_dirs(),
      options_.whole_file, options_.checksum, options_.delete_);
  return absl::OkStatus();
}

absl::Status CdcRsyncClient::ReceiveDeletedFiles() {
  LOG_INFO("Receiving path of deleted files");
  std::string current_directory;

  progress_.StartDeleteFiles();
  for (;;) {
    AddDeletedFilesResponse response;
    absl::Status status =
        message_pump_.ReceiveMessage(PacketType::kAddDeletedFiles, &response);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to receive AddDeletedFilesResponse");
    }

    // An empty response indicates that all files have been sent.
    if (response.files_size() == 0 && response.dirs_size() == 0) {
      break;
    }

    // Print info. Don't use path::Join(), it would mess up slashes.
    for (const std::string& file : response.files()) {
      progress_.ReportFileDeleted(response.directory() + file);
    }
    for (const std::string& dir : response.dirs()) {
      progress_.ReportDirDeleted(response.directory() + dir);
    }
  }
  progress_.Finish();

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::ReceiveFileIndices(
    const char* file_type, std::vector<uint32_t>* file_indices) {
  LOG_INFO("Receiving indices of %s files", file_type);

  for (;;) {
    AddFileIndicesResponse response;
    absl::Status status =
        message_pump_.ReceiveMessage(PacketType::kAddFileIndices, &response);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to receive AddFileIndicesResponse");
    }

    // An empty response indicates that all files have been sent.
    if (response.client_indices_size() == 0) {
      break;
    }

    // Record file indices.
    file_indices->insert(file_indices->end(), response.client_indices().begin(),
                         response.client_indices().end());
  }

  // Validate indices.
  for (uint32_t index : *file_indices) {
    if (index >= files_.size()) {
      return MakeStatus("Received invalid index %u", index);
    }
  }

  LOG_INFO("Received %u indices of %s files", file_indices->size(), file_type);

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::SendMissingFiles() {
  if (missing_file_indices_.empty()) {
    return absl::OkStatus();
  }

  LOG_INFO("Sending missing files");

  if (options_.dry_run) {
    for (uint32_t client_index : missing_file_indices_) {
      const ClientFileInfo& file = files_[client_index];
      progress_.StartCopy(file.path.substr(file.base_dir_len), file.size);
      progress_.Finish();
    }
    return absl::OkStatus();
  }

  // This part is (optionally) compressed.
  if (options_.compress) {
    absl::Status status = StartCompressionStream();
    if (!status.ok()) {
      return WrapStatus(status, "Failed to start compression process");
    }
  }

  ParallelFileOpener file_opener(&files_, missing_file_indices_);

  constexpr size_t kBufferSize = 128 * 1024;
  for (uint32_t server_index = 0; server_index < missing_file_indices_.size();
       ++server_index) {
    uint32_t client_index = missing_file_indices_[server_index];
    const ClientFileInfo& file = files_[client_index];

    LOG_INFO("%s", file.path);
    progress_.StartCopy(file.path.substr(file.base_dir_len), file.size);
    SendMissingFileDataRequest request;
    request.set_server_index(server_index);
    absl::Status status =
        message_pump_.SendMessage(PacketType::kSendMissingFileData, request);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to send SendMissingFileDataRequest");
    }
    ProgressTracker* progress = &progress_;
    auto handler = [message_pump = &message_pump_, progress](const void* data,
                                                             size_t size) {
      progress->ReportCopyProgress(size);
      return message_pump->SendRawData(data, size);
    };

    FILE* fp = file_opener.GetNextOpenFile();
    if (!fp) {
      return MakeStatus("Failed to open file '%s'", file.path);
    }
    status = path::StreamReadFileContents(fp, kBufferSize, handler);
    fclose(fp);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to read file %s", file.path);
    }

    progress_.Finish();
  }

  if (options_.compress) {
    absl::Status status = StopCompressionStream();
    if (!status.ok()) {
      return WrapStatus(status, "Failed to stop compression process");
    }
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::ReceiveSignaturesAndSendDelta() {
  if (changed_file_indices_.empty()) {
    return absl::OkStatus();
  }

  if (options_.dry_run) {
    for (uint32_t client_index : changed_file_indices_) {
      const ClientFileInfo& file = files_[client_index];
      progress_.StartSync(file.path.substr(file.base_dir_len), file.size,
                          file.size);
      progress_.ReportSyncProgress(file.size, file.size);
      progress_.Finish();
    }
    return absl::OkStatus();
  }

  LOG_INFO("Receiving signatures and sending deltas of changed files");

  // This part is (optionally) compressed.
  if (options_.compress) {
    absl::Status status = StartCompressionStream();
    if (!status.ok()) {
      return WrapStatus(status, "Failed to start compression process");
    }
  }

  CdcInterface cdc(&message_pump_);

  // Open files in parallel. Speeds up many small file case.
  ParallelFileOpener file_opener(&files_, changed_file_indices_);

  std::string signature_data;
  for (uint32_t server_index = 0; server_index < changed_file_indices_.size();
       ++server_index) {
    uint32_t client_index = changed_file_indices_[server_index];
    const ClientFileInfo& file = files_[client_index];

    SendSignatureResponse response;
    absl::Status status =
        message_pump_.ReceiveMessage(PacketType::kAddSignatures, &response);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to receive SendSignatureResponse");
    }

    // Validate index.
    if (response.client_index() != client_index) {
      return MakeStatus("Received invalid index %u. Expected %u.",
                        response.client_index(), client_index);
    }

    LOG_INFO("%s", file.path);
    progress_.StartSync(file.path.substr(file.base_dir_len), file.size,
                        response.server_file_size());

    FILE* fp = file_opener.GetNextOpenFile();
    if (!fp) {
      return MakeStatus("Failed to open file '%s'", file.path);
    }

    status = cdc.ReceiveSignatureAndCreateAndSendDiff(fp, &progress_);
    fclose(fp);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to sync file %s", file.path);
    }

    progress_.Finish();
  }

  if (options_.compress) {
    absl::Status status = StopCompressionStream();
    if (!status.ok()) {
      return WrapStatus(status, "Failed to stop compression process");
    }
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::StartCompressionStream() {
  assert(!compression_stream_);

  // Notify server that data is compressed from now on.
  ToggleCompressionRequest request;
  absl::Status status =
      message_pump_.SendMessage(PacketType::kToggleCompression, request);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send ToggleCompressionRequest");
  }

  // Make sure the sender thread is idle.
  message_pump_.FlushOutgoingQueue();

  // Set up compression stream.
  uint32_t num_threads = std::thread::hardware_concurrency();
  compression_stream_ = std::make_unique<ZstdStream>(
      &socket_, options_.compress_level, num_threads);

  // Redirect the |message_pump_| output to the compression stream.
  message_pump_.RedirectOutput([this](const void* data, size_t size) {
    LOG_VERBOSE("Compressing packet of size %u", size);
    return compression_stream_->Write(data, size);
  });

  // The pipes are now set up like this:
  // |message_pump_| -> |compression_stream_| -> |socket_|.

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::StopCompressionStream() {
  assert(compression_stream_);

  // Finish writing to |compression_process_|'s stdin and change back to
  // writing to the actual network socket.
  message_pump_.FlushOutgoingQueue();
  message_pump_.RedirectOutput(nullptr);

  // Finish compression stream and reset.
  RETURN_IF_ERROR(compression_stream_->Finish(),
                  "Failed to finish compression stream");
  compression_stream_.reset();

  // Wait for the server ack. This must be done before sending more data.
  ToggleCompressionResponse response;
  absl::Status status =
      message_pump_.ReceiveMessage(PacketType::kToggleCompression, &response);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive ToggleCompressionResponse");
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::PullSync() {
  absl::Status status = FindLocalDestinationFiles();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to find files in destination");
  }

  status = ReceiveRemoteSourceFiles();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive remote source files");
  }

  status = DiffFilesLocally();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to compute file difference");
  }

  if (options_.delete_) {
    status = RemoveExtraneousLocalFilesAndDirs();
    if (!status.ok()) {
      return WrapStatus(status, "Failed to delete local files and directories");
    }
  }

  if (!options_.dry_run) {
    status = CreateMissingLocalDirs();
    if (!status.ok()) {
      return WrapStatus(status, "Failed to create missing directories");
    }
  }

  status = SendFileIndices("missing", pull_diff_.missing_files);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send indices of missing files");
  }

  status = ReceiveMissingFiles();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive missing files");
  }

  status = SendFileIndices("changed", pull_diff_.changed_files);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send indices of changed files");
  }

  status = SendSignaturesAndReceiveDelta();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send signatures and receive delta");
  }

  ShutdownRequest shutdown_request;
  status = message_pump_.SendMessage(PacketType::kShutdown, shutdown_request);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to send shutdown request");
  }

  ShutdownResponse response;
  status = message_pump_.ReceiveMessage(PacketType::kShutdown, &response);
  if (!status.ok()) {
    return WrapStatus(status, "Failed to receive shutdown response");
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::FindLocalDestinationFiles() {
  Stopwatch stopwatch;

  local_destination_ = destination_;
  path::FixPathSeparators(&local_destination_);
  RETURN_IF_ERROR(path::ExpandPathVariables(&local_destination_),
                  "Failed to expand destination '%s'", local_destination_);
#if !PLATFORM_WINDOWS
  while (local_destination_.size() > 1 && local_destination_.back() == '/' &&
         local_destination_[local_destination_.size() - 2] == '/') {
    local_destination_.pop_back();
  }
#endif
  path::EnsureEndsWithPathSeparator(&local_destination_);

  local_copy_dest_ = options_.copy_dest;
  if (!local_copy_dest_.empty()) {
    path::FixPathSeparators(&local_copy_dest_);
    RETURN_IF_ERROR(path::ExpandPathVariables(&local_copy_dest_),
                    "Failed to expand copy_dest '%s'", local_copy_dest_);
#if !PLATFORM_WINDOWS
    while (local_copy_dest_.size() > 1 && local_copy_dest_.back() == '/' &&
           local_copy_dest_[local_copy_dest_.size() - 2] == '/') {
      local_copy_dest_.pop_back();
    }
#endif
    path::EnsureEndsWithPathSeparator(&local_copy_dest_);
  }

  for (const PathFilter::Rule& rule : options_.filter.GetRules()) {
    std::string fixed_pattern = rule.pattern;
    path::FixPathSeparators(&fixed_pattern);
    local_path_filter_.AddRule(rule.type, std::move(fixed_pattern));
  }

  FileFinder finder;
  LOG_INFO("Finding all files in local destination folder '%s'",
           local_destination_);
  RETURN_IF_ERROR(finder.AddFiles(local_destination_, options_.recursive,
                                  &local_path_filter_),
                  "Failed to search '%s'", local_destination_);

  if (!local_copy_dest_.empty()) {
    LOG_INFO("Finding all files in local copy-dest folder '%s'",
             local_copy_dest_);
    RETURN_IF_ERROR(finder.AddFiles(local_copy_dest_, options_.recursive,
                                    &local_path_filter_),
                    "Failed to search '%s'", local_copy_dest_);
  }

  finder.ReleaseFiles(&local_files_, &local_dirs_);
  LOG_INFO("Found %u local destination files in %0.3f seconds",
           local_files_.size(), stopwatch.ElapsedSeconds());
  return absl::OkStatus();
}

absl::Status CdcRsyncClient::ReceiveRemoteSourceFiles() {
  LOG_INFO("Receiving remote source files");
  progress_.StartFindFiles();

  for (;;) {
    AddFilesRequest request;
    absl::Status status =
        message_pump_.ReceiveMessage(PacketType::kAddFiles, &request);
    if (!status.ok()) {
      return WrapStatus(status, "Failed to receive AddFilesRequest");
    }

    if (request.files_size() == 0 && request.dirs_size() == 0) {
      break;
    }

    std::string current_directory = request.directory();
    path::FixPathSeparators(&current_directory);

    for (const AddFilesRequest::File& file : request.files()) {
      uint32_t remote_index = static_cast<uint32_t>(remote_files_.size());
      remote_files_.emplace_back(path::Join(current_directory, file.filename()),
                                 file.modified_time(), file.size(),
                                 remote_index, nullptr);
      progress_.ReportFileFound();
    }
    for (const std::string& dir : request.dirs()) {
      uint32_t remote_index = static_cast<uint32_t>(remote_dirs_.size());
      remote_dirs_.emplace_back(path::Join(current_directory, dir),
                                remote_index, nullptr);
      progress_.ReportDirFound();
    }
  }

  progress_.Finish();
  return absl::OkStatus();
}

absl::Status CdcRsyncClient::DiffFilesLocally() {
  LOG_INFO("Diffing remote and local files");
  const bool double_check_missing = options_.relative && !options_.recursive;
  pull_diff_ = file_diff::Generate(
      std::move(remote_files_), std::move(local_files_),
      std::move(remote_dirs_), std::move(local_dirs_), local_destination_,
      local_copy_dest_, double_check_missing);

  SendFileStatsResponse response = file_diff::AdjustToFlagsAndGetStats(
      options_.existing, options_.checksum, options_.whole_file, &pull_diff_);

  progress_.ReportFileStats(
      response.num_missing_files(), response.num_extraneous_files(),
      response.num_matching_files(), response.num_changed_files(),
      response.total_missing_bytes(), response.total_changed_client_bytes(),
      response.total_changed_server_bytes(), response.num_missing_dirs(),
      response.num_extraneous_dirs(), response.num_matching_dirs(),
      options_.whole_file, options_.checksum, options_.delete_);
  return absl::OkStatus();
}

absl::Status CdcRsyncClient::RemoveExtraneousLocalFilesAndDirs() {
  progress_.StartDeleteFiles();

  for (const FileInfo& file : pull_diff_.extraneous_files) {
    std::string filepath = path::Join(local_destination_, file.filepath);
    if (!options_.dry_run) {
      LOG_INFO("Removing %s", filepath.c_str());
      RETURN_IF_ERROR(path::RemoveFile(filepath), "Failed to remove '%s'",
                      filepath);
    }
    progress_.ReportFileDeleted(file.filepath);
  }

  std::sort(pull_diff_.extraneous_dirs.begin(),
            pull_diff_.extraneous_dirs.end(),
            [](const DirInfo& dir1, const DirInfo& dir2) {
              return dir1.filepath > dir2.filepath;
            });
  for (const DirInfo& dir : pull_diff_.extraneous_dirs) {
    std::string dirpath = path::Join(local_destination_, dir.filepath);
    if (!options_.dry_run) {
      LOG_INFO("Removing %s", dirpath.c_str());
      RETURN_IF_ERROR(path::RemoveFile(dirpath), "Failed to remove '%s'",
                      dirpath);
    }
    progress_.ReportDirDeleted(dir.filepath);
  }

  progress_.Finish();
  return absl::OkStatus();
}

absl::Status CdcRsyncClient::CreateMissingLocalDirs() {
  for (const DirInfo& dir : pull_diff_.missing_dirs) {
    std::string dirpath = path::Join(local_destination_, dir.filepath);
    if (path::FileExists(dirpath)) {
      RETURN_IF_ERROR(
          path::RemoveFile(dirpath),
          "Failed to remove file '%s' before creating folder '%s'", dirpath,
          dirpath);
    }
    RETURN_IF_ERROR(path::CreateDirRec(dirpath),
                    "Failed to create directory '%s'", dirpath);
  }
  return absl::OkStatus();
}

template <typename T>
absl::Status CdcRsyncClient::SendFileIndices(const char* file_type,
                                             const std::vector<T>& files) {
  LOG_INFO("Sending indices of %s files to server", file_type);
  constexpr char error_fmt[] = "Failed to send indices of %s files.";

  AddFileIndicesResponse response;
  absl::Status status;
  for (const T& file : files) {
    response.add_client_indices(file.client_index);

    constexpr int kMaxBatchSize = 4000;
    if (response.client_indices_size() >= kMaxBatchSize) {
      status = message_pump_.SendMessage(PacketType::kAddFileIndices, response);
      response.clear_client_indices();
    }

    if (!status.ok()) {
      return WrapStatus(status, error_fmt, file_type);
    }
  }

  if (response.client_indices_size() > 0) {
    status = message_pump_.SendMessage(PacketType::kAddFileIndices, response);
    if (!status.ok()) {
      return WrapStatus(status, error_fmt, file_type);
    }
    response.clear_client_indices();
  }

  status = message_pump_.SendMessage(PacketType::kAddFileIndices, response);
  if (!status.ok()) {
    return WrapStatus(status, error_fmt, file_type);
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::ReceiveMissingFiles() {
  if (pull_diff_.missing_files.empty()) {
    return absl::OkStatus();
  }

  LOG_INFO("Receiving missing files");

  if (options_.dry_run) {
    for (const FileInfo& file : pull_diff_.missing_files) {
      progress_.StartCopy(file.filepath, file.size);
      progress_.Finish();
    }
    return absl::OkStatus();
  }

  if (options_.compress) {
    ToggleCompressionRequest request;
    RETURN_IF_ERROR(
        message_pump_.ReceiveMessage(PacketType::kToggleCompression, &request),
        "Failed to receive ToggleCompressionRequest");
  }

  Threadpool finalize_pool(kNumFinalizerThreads);

  for (uint32_t server_index = 0; server_index < pull_diff_.missing_files.size();
       ++server_index) {
    const FileInfo& file = pull_diff_.missing_files[server_index];
    std::string filepath = path::Join(local_destination_, file.filepath);
    LOG_INFO("%s", filepath.c_str());

    progress_.StartCopy(file.filepath, file.size);

    SendMissingFileDataRequest request;
    RETURN_IF_ERROR(message_pump_.ReceiveMessage(
                        PacketType::kSendMissingFileData, &request),
                    "Failed to receive SendMissingFileDataRequest");

    if (request.server_index() != server_index) {
      return MakeStatus("Received wrong server index %u. Expected %u.",
                        request.server_index(), server_index);
    }

    if (path::DirExists(filepath)) {
      RETURN_IF_ERROR(path::RemoveFile(filepath),
                      "Failed to remove folder '%s' before creating file '%s'",
                      filepath, filepath);
    }

    std::string dir = path::DirName(filepath);
    RETURN_IF_ERROR(path::CreateDirRec(dir),
                    "Failed to create directory '%s'", dir);

    Buffer buffer;
    bool is_executable = false;
    bool first_chunk = true;
    ProgressTracker* progress = &progress_;
    auto handler = [message_pump = &message_pump_, &buffer, &is_executable,
                    &first_chunk, progress](const void** data, size_t* size) {
      absl::Status status = message_pump->ReceiveRawData(&buffer);
      if (!status.ok()) {
        return status;
      }

      *data = buffer.size() > 0 ? buffer.data() : nullptr;
      *size = buffer.size();
      if (buffer.size() > 0) {
        progress->ReportCopyProgress(buffer.size());
      }

      if (first_chunk && buffer.size() > 0) {
        first_chunk = false;
        is_executable = Util::IsExecutable(buffer.data(), buffer.size());
      }

      return absl::OkStatus();
    };

    absl::StatusOr<FILE*> fp = path::OpenFile(filepath, "wb");
    if (!fp.ok()) {
      return fp.status();
    }

    absl::Status write_status = path::StreamWriteFileContents(*fp, handler);
    finalize_pool.QueueTask(std::make_unique<PullFinalizeCopiedFileTask>(
        *fp, file, filepath, is_executable, write_status));
    finalize_pool.WaitForQueuedTasksAtMost(kMaxQueueSize);

    if (server_index + 1 == pull_diff_.missing_files.size()) {
      finalize_pool.Wait();
    }

    for (std::unique_ptr<Task> task = finalize_pool.TryGetCompletedTask();
         task != nullptr; task = finalize_pool.TryGetCompletedTask()) {
      const auto* finalize_task =
          static_cast<PullFinalizeCopiedFileTask*>(task.get());
      if (!finalize_task->Status().ok()) {
        finalize_pool.Wait();
        return finalize_task->Status();
      }
    }

    progress_.Finish();
  }

  if (options_.compress) {
    ToggleCompressionResponse response;
    RETURN_IF_ERROR(
        message_pump_.SendMessage(PacketType::kToggleCompression, response),
        "Failed to send ToggleCompressionResponse");
  }

  return absl::OkStatus();
}

absl::Status CdcRsyncClient::SendSignaturesAndReceiveDelta() {
  if (pull_diff_.changed_files.empty()) {
    return absl::OkStatus();
  }

  if (options_.dry_run) {
    for (const ChangedFileInfo& file : pull_diff_.changed_files) {
      progress_.StartSync(file.filepath, file.client_size, file.server_size);
      progress_.ReportSyncProgress(file.client_size, file.server_size);
      progress_.Finish();
    }
    return absl::OkStatus();
  }

  LOG_INFO("Sending signatures and receiving deltas of changed files");

  if (options_.compress) {
    ToggleCompressionRequest request;
    RETURN_IF_ERROR(
        message_pump_.ReceiveMessage(PacketType::kToggleCompression, &request),
        "Failed to receive ToggleCompressionRequest");
  }

  CdcInterface cdc(&message_pump_);

  std::atomic<bool> abort_patching{false};
  // Declare finalize_pool before patch_pool so patch_pool always shuts down
  // and joins before finalize_pool is destroyed (patch_pool's callback
  // references finalize_pool).
  Threadpool finalize_pool(kNumFinalizerThreads);
  Threadpool patch_pool(1);

  patch_pool.SetTaskCompletedCallback(
      [&finalize_pool](std::unique_ptr<Task> task) {
        finalize_pool.QueueTask(std::move(task));
        finalize_pool.WaitForQueuedTasksAtMost(kMaxQueueSize);
      });

  absl::Status first_patch_error;
  auto drain_completed_tasks = [&finalize_pool, &first_patch_error]() {
    for (std::unique_ptr<Task> task = finalize_pool.TryGetCompletedTask();
         task != nullptr; task = finalize_pool.TryGetCompletedTask()) {
      const auto* patch_task = static_cast<PullPatchTask*>(task.get());
      const std::string& task_path = patch_task->File().filepath;
      if (!patch_task->Status().ok()) {
        if (first_patch_error.ok() ||
            (absl::IsCancelled(first_patch_error) &&
             !absl::IsCancelled(patch_task->Status()))) {
          first_patch_error = WrapStatus(
              patch_task->Status(), "Failed to patch file '%s'", task_path);
        }
      } else {
        LOG_INFO("Finished patching file %s", task_path.c_str());
      }
    }
  };

  for (uint32_t server_index = 0; server_index < pull_diff_.changed_files.size();
       ++server_index) {
    if (abort_patching.load(std::memory_order_acquire)) {
      break;
    }
    const ChangedFileInfo& file = pull_diff_.changed_files[server_index];
    std::string base_filepath = path::Join(
        file.base_dir ? file.base_dir : local_destination_, file.filepath);
    std::string target_filepath = path::Join(local_destination_, file.filepath);
    LOG_INFO("%s -> %s", base_filepath, target_filepath);

    SendSignatureResponse response;
    response.set_client_index(file.client_index);
    response.set_server_file_size(file.server_size);
    RETURN_IF_ERROR(
        message_pump_.SendMessage(PacketType::kAddSignatures, response),
        "Failed to send SendSignatureResponse");

    RETURN_IF_ERROR(cdc.CreateAndSendSignature(base_filepath));

    patch_pool.QueueTask(std::make_unique<PullPatchTask>(
        base_filepath, target_filepath, file, &cdc, &progress_,
        &abort_patching));

    drain_completed_tasks();
    if (!first_patch_error.ok()) {
      break;
    }
  }

  patch_pool.Wait();
  finalize_pool.Wait();
  drain_completed_tasks();
  if (!first_patch_error.ok()) {
    return first_patch_error;
  }

  if (options_.compress) {
    ToggleCompressionResponse response;
    RETURN_IF_ERROR(
        message_pump_.SendMessage(PacketType::kToggleCompression, response),
        "Failed to send ToggleCompressionResponse");
  }

  LOG_INFO("Successfully synced %u files", pull_diff_.changed_files.size());
  return absl::OkStatus();
}

void CdcRsyncClient::Thread_OnPackageReceived(PacketType type) {
  if (!options_.pull || type != PacketType::kToggleCompression) {
    return;
  }

  // Turn on decompression (pull mode only).
  message_pump_.RedirectInput(std::make_unique<UnzstdStream>(&socket_));
}

}  // namespace cdc_ft
