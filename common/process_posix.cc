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

#include "common/process.h"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/prctl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cassert>
#include <mutex>
#include <thread>
#include <vector>

#include "common/status.h"
#include "common/stopwatch.h"
#include "common/util.h"

namespace cdc_ft {
namespace {

class ScopedFd {
 public:
  ScopedFd() = default;
  explicit ScopedFd(int fd) : fd_(fd) {}
  ~ScopedFd() { Close(); }

  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;

  ScopedFd(ScopedFd&& other) noexcept : fd_(other.fd_) { other.fd_ = -1; }
  ScopedFd& operator=(ScopedFd&& other) noexcept {
    if (this != &other) {
      Close();
      fd_ = other.fd_;
      other.fd_ = -1;
    }
    return *this;
  }

  int Get() const { return fd_; }
  bool IsValid() const { return fd_ >= 0; }

  int Release() {
    int fd = fd_;
    fd_ = -1;
    return fd;
  }

  void Close() {
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
  }

 private:
  int fd_ = -1;
};

absl::Status CreatePipeCloexec(ScopedFd* read_end, ScopedFd* write_end) {
  int fds[2] = {-1, -1};
  if (pipe2(fds, O_CLOEXEC) != 0) {
    return MakeStatus("pipe2() failed: %s", Util::GetLastStrError());
  }
  *read_end = ScopedFd(fds[0]);
  *write_end = ScopedFd(fds[1]);
  return absl::OkStatus();
}

absl::Status SetNonBlocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1) {
    return MakeStatus("fcntl(F_GETFL) failed: %s", Util::GetLastStrError());
  }
  if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1) {
    return MakeStatus("fcntl(F_SETFL) failed: %s", Util::GetLastStrError());
  }
  return absl::OkStatus();
}

uint32_t DecodeWaitStatus(int wstatus) {
  if (WIFEXITED(wstatus)) {
    return static_cast<uint32_t>(WEXITSTATUS(wstatus));
  }
  if (WIFSIGNALED(wstatus)) {
    return static_cast<uint32_t>(128 + WTERMSIG(wstatus));
  }
  return Process::kExitCodeFailedToGetExitCode;
}

class PosixProcess : public Process {
 public:
  explicit PosixProcess(const ProcessStartInfo& start_info)
      : Process(start_info) {}

  ~PosixProcess() override {
    if (start_info_.HasFlag(ProcessFlags::kDetached)) {
      StopWorker();
      CloseFds();
    } else {
      Terminate().IgnoreError();
    }
  }

  absl::Status Start() override {
    LOG_INFO("Starting process %s", start_info_.command.c_str());

    if (!start_info_.stdout_handler && start_info_.forward_output_to_log) {
      start_info_.stdout_handler = [name = start_info_.Name() + "_stdout"](
                                       const char* data, size_t size) {
        return LogOutput(name.c_str(), data, size);
      };
    }
    if (!start_info_.stderr_handler && start_info_.forward_output_to_log) {
      start_info_.stderr_handler = [name = start_info_.Name() + "_stderr"](
                                       const char* data, size_t size) {
        return LogOutput(name.c_str(), data, size, LogLevel::kError);
      };
    }

    ScopedFd stdin_read, stdin_write;
    if (start_info_.redirect_stdin) {
      absl::Status status = CreatePipeCloexec(&stdin_read, &stdin_write);
      if (!status.ok()) {
        return WrapStatus(status, "Failed to set up stdin pipes");
      }
    }

    ScopedFd stdout_read, stdout_write;
    if (start_info_.stdout_handler) {
      absl::Status status = CreatePipeCloexec(&stdout_read, &stdout_write);
      if (!status.ok()) {
        return WrapStatus(status, "Failed to set up stdout pipes");
      }
      status = SetNonBlocking(stdout_read.Get());
      if (!status.ok()) return status;
    }

    ScopedFd stderr_read, stderr_write;
    if (start_info_.stderr_handler) {
      absl::Status status = CreatePipeCloexec(&stderr_read, &stderr_write);
      if (!status.ok()) {
        return WrapStatus(status, "Failed to set up stderr pipes");
      }
      status = SetNonBlocking(stderr_read.Get());
      if (!status.ok()) return status;
    }

    ScopedFd wakeup_read, wakeup_write;
    {
      absl::Status status = CreatePipeCloexec(&wakeup_read, &wakeup_write);
      if (!status.ok()) {
        return WrapStatus(status, "Failed to set up wakeup pipe");
      }
      status = SetNonBlocking(wakeup_read.Get());
      if (!status.ok()) return status;
      status = SetNonBlocking(wakeup_write.Get());
      if (!status.ok()) return status;
    }

    const bool detached = start_info_.HasFlag(ProcessFlags::kDetached);
    const pid_t parent_pid = getpid();
    const char* cmd_cstr = start_info_.command.c_str();
    const char* startup_dir_cstr =
        start_info_.startup_dir.empty() ? nullptr
                                        : start_info_.startup_dir.c_str();
    const int child_stdin = stdin_read.Get();
    const int child_stdout = stdout_write.Get();
    const int child_stderr = stderr_write.Get();

    pid_t pid = fork();
    if (pid < 0) {
      return MakeStatus("fork() failed: %s", Util::GetLastStrError());
    }

    if (pid == 0) {
      // Child process: only call async-signal-safe functions here.
      if (detached) {
        setsid();
      } else {
        setpgid(0, 0);
        prctl(PR_SET_PDEATHSIG, SIGTERM);
        if (getppid() != parent_pid) {
          _exit(127);
        }
      }

      if (child_stdin >= 0 && dup2(child_stdin, STDIN_FILENO) < 0) {
        _exit(127);
      }
      if (child_stdout >= 0 && dup2(child_stdout, STDOUT_FILENO) < 0) {
        _exit(127);
      }
      if (child_stderr >= 0 && dup2(child_stderr, STDERR_FILENO) < 0) {
        _exit(127);
      }

      if (startup_dir_cstr && chdir(startup_dir_cstr) != 0) {
        _exit(127);
      }

      execl("/bin/sh", "sh", "-c", cmd_cstr, static_cast<char*>(nullptr));
      _exit(127);
    }

    // Parent process.
    if (!detached) {
      // Also set pgid in parent to eliminate race with Terminate().
      setpgid(pid, pid);
    }

    // Close child-side pipe ends.
    stdin_read.Close();
    stdout_write.Close();
    stderr_write.Close();

    pid_ = pid;
    {
      std::lock_guard<std::mutex> lock(exit_mutex_);
      started_ = true;
      exit_code_ = Process::kExitCodeStillRunning;
    }
    stdin_write_fd_ = std::move(stdin_write);
    stdout_read_fd_ = std::move(stdout_read);
    stderr_read_fd_ = std::move(stderr_read);
    wakeup_read_fd_ = std::move(wakeup_read);
    wakeup_write_fd_ = std::move(wakeup_write);

    worker_ = std::thread([this]() { ThreadWorkerMain(); });
    return absl::OkStatus();
  }

  absl::Status RunUntil(std::function<bool()> exit_condition) override {
    if (!started_) {
      return MakeStatus("Process was never started");
    }

    while (!exit_condition()) {
      Util::Sleep(10);

      absl::Status status = GetStatus();
      if (!status.ok()) return status;
      if (HasExited()) return absl::OkStatus();
    }

    return absl::OkStatus();
  }

  absl::Status Terminate() override {
    StopWorker();

    std::string error_msg;
    if (pid_ > 0 && !HasExited()) {
      const bool detached = start_info_.HasFlag(ProcessFlags::kDetached);
      const pid_t kill_target = detached ? pid_ : -pid_;
      if (kill(kill_target, SIGTERM) != 0 && errno != ESRCH) {
        error_msg = Util::GetLastStrError();
      } else {
        // Wait briefly for graceful exit, then force kill to avoid zombies.
        Stopwatch timer;
        bool reaped = false;
        while (timer.ElapsedSeconds() < 0.2) {
          int wstatus = 0;
          pid_t res = waitpid(pid_, &wstatus, WNOHANG);
          if (res == pid_) {
            RecordExit(wstatus);
            reaped = true;
            break;
          }
          if (res < 0 && errno == ECHILD) {
            reaped = true;
            break;
          }
          Util::Sleep(10);
        }
        if (!reaped) {
          kill(kill_target, SIGKILL);
          int wstatus = 0;
          pid_t res;
          do {
            res = waitpid(pid_, &wstatus, 0);
          } while (res < 0 && errno == EINTR);
          if (res == pid_) {
            RecordExit(wstatus);
          }
        }
      }
    }

    CloseFds();
    pid_ = -1;

    if (!error_msg.empty()) {
      return MakeStatus("kill() failed: %s", error_msg);
    }
    return absl::OkStatus();
  }

  absl::Status WriteToStdIn(const void* data, size_t size) override {
    if (!start_info_.redirect_stdin) {
      return absl::FailedPreconditionError("Stdin not redirected");
    }
    if (!stdin_write_fd_.IsValid()) {
      return absl::FailedPreconditionError("Stdin pipe is closed");
    }

    const char* ptr = static_cast<const char*>(data);
    size_t remaining = size;
    while (remaining > 0) {
      ssize_t written = write(stdin_write_fd_.Get(), ptr, remaining);
      if (written < 0) {
        if (errno == EINTR) continue;
        return MakeStatus("write() failed: %s", Util::GetLastStrError());
      }
      ptr += written;
      remaining -= static_cast<size_t>(written);
    }
    return absl::OkStatus();
  }

  void CloseStdIn() override {
    assert(start_info_.redirect_stdin);
    stdin_write_fd_.Close();
  }

  bool HasExited() const override {
    std::lock_guard<std::mutex> lock(exit_mutex_);
    return has_exited_;
  }

  uint32_t ExitCode() const override {
    std::lock_guard<std::mutex> lock(exit_mutex_);
    if (!started_) return kExitCodeNotStarted;
    return exit_code_;
  }

  absl::Status GetStatus() const override {
    std::lock_guard<std::mutex> lock(status_mutex_);
    return status_;
  }

 private:
  void SetStatus(absl::Status status) {
    LOG_DEBUG("Setting status %s of process %s", status.ToString().c_str(),
              start_info_.Name().c_str());
    std::lock_guard<std::mutex> lock(status_mutex_);
    status_ = std::move(status);
  }

  void RecordExit(int wstatus) {
    std::lock_guard<std::mutex> lock(exit_mutex_);
    has_exited_ = true;
    exit_code_ = DecodeWaitStatus(wstatus);
  }

  // Drains all currently readable bytes from |fd| and invokes |handler|.
  // Returns true if EOF was reached (or an error closed the pipe).
  bool DrainFd(int fd, const ProcessStartInfo::OutputHandler& handler) {
    char buffer[4096];
    for (;;) {
      ssize_t n = read(fd, buffer, sizeof(buffer) - 1);
      if (n > 0) {
        buffer[n] = '\0';
        absl::Status status = handler(buffer, static_cast<size_t>(n));
        if (!status.ok()) {
          LOG_DEBUG("%s",
                    WrapStatus(status, "Output handler failed").ToString());
        }
        continue;
      }
      if (n == 0) {
        return true;  // EOF
      }
      if (errno == EINTR) {
        continue;
      }
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        return false;
      }
      SetStatus(MakeStatus("read() failed: %s", Util::GetLastStrError()));
      return true;
    }
  }

  void ThreadWorkerMain() {
    bool stdout_open = stdout_read_fd_.IsValid();
    bool stderr_open = stderr_read_fd_.IsValid();
    bool child_exited = false;
    int child_wstatus = 0;

    for (;;) {
      std::vector<pollfd> pfds;
      pfds.push_back({wakeup_read_fd_.Get(), POLLIN, 0});
      size_t stdout_idx = SIZE_MAX;
      size_t stderr_idx = SIZE_MAX;
      if (stdout_open) {
        stdout_idx = pfds.size();
        pfds.push_back({stdout_read_fd_.Get(), POLLIN, 0});
      }
      if (stderr_open) {
        stderr_idx = pfds.size();
        pfds.push_back({stderr_read_fd_.Get(), POLLIN, 0});
      }

      // If no pipes remain open and the child hasn't exited yet, wait briefly
      // with poll() so Shutdown() can still wake us promptly.
      int timeout_ms = 20;
      int rc = poll(pfds.data(), static_cast<nfds_t>(pfds.size()), timeout_ms);
      if (rc < 0) {
        if (errno == EINTR) continue;
        SetStatus(MakeStatus("poll() failed: %s", Util::GetLastStrError()));
        return;
      }

      if (pfds[0].revents & POLLIN) {
        // Shutdown() signaled.
        return;
      }

      if (stdout_idx != SIZE_MAX &&
          (pfds[stdout_idx].revents & (POLLIN | POLLHUP | POLLERR))) {
        if (DrainFd(stdout_read_fd_.Get(), start_info_.stdout_handler)) {
          stdout_open = false;
        }
      }

      if (stderr_idx != SIZE_MAX &&
          (pfds[stderr_idx].revents & (POLLIN | POLLHUP | POLLERR))) {
        if (DrainFd(stderr_read_fd_.Get(), start_info_.stderr_handler)) {
          stderr_open = false;
        }
      }

      if (!child_exited) {
        pid_t wres = waitpid(pid_, &child_wstatus, WNOHANG);
        if (wres == pid_) {
          child_exited = true;
        } else if (wres < 0 && errno != EINTR) {
          SetStatus(
              MakeStatus("waitpid() failed: %s", Util::GetLastStrError()));
          return;
        }
      }

      if (child_exited) {
        // Drain any buffered stdout/stderr written right before exit so error
        // markers are not lost.
        if (stdout_open) {
          DrainFd(stdout_read_fd_.Get(), start_info_.stdout_handler);
        }
        if (stderr_open) {
          DrainFd(stderr_read_fd_.Get(), start_info_.stderr_handler);
        }
        RecordExit(child_wstatus);
        return;
      }
    }
  }

  void StopWorker() {
    if (wakeup_write_fd_.IsValid()) {
      char byte = 1;
      ssize_t unused = write(wakeup_write_fd_.Get(), &byte, 1);
      (void)unused;
    }
    if (worker_.joinable()) {
      worker_.join();
    }
  }

  void CloseFds() {
    stdin_write_fd_.Close();
    stdout_read_fd_.Close();
    stderr_read_fd_.Close();
    wakeup_read_fd_.Close();
    wakeup_write_fd_.Close();
  }

  pid_t pid_ = -1;
  bool started_ = false;

  ScopedFd stdin_write_fd_;
  ScopedFd stdout_read_fd_;
  ScopedFd stderr_read_fd_;
  ScopedFd wakeup_read_fd_;
  ScopedFd wakeup_write_fd_;

  std::thread worker_;

  mutable std::mutex status_mutex_;
  absl::Status status_;

  mutable std::mutex exit_mutex_;
  bool has_exited_ = false;
  uint32_t exit_code_ = Process::kExitCodeNotStarted;
};

}  // namespace

PosixProcessFactory::~PosixProcessFactory() = default;

std::unique_ptr<Process> PosixProcessFactory::Create(
    const ProcessStartInfo& start_info) {
  return std::unique_ptr<Process>(new PosixProcess(start_info));
}

}  // namespace cdc_ft
