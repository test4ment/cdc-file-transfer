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

#include <atomic>
#include <string>

#include "common/log.h"
#include "common/status_test_macros.h"
#include "gtest/gtest.h"

namespace cdc_ft {
namespace {

class PosixProcessTest : public ::testing::Test {
 public:
  void SetUp() override {
    Log::Initialize(std::make_unique<ConsoleLog>(LogLevel::kInfo));
  }

  void TearDown() override { Log::Shutdown(); }

 protected:
  PosixProcessFactory process_factory_;
};

TEST_F(PosixProcessTest, ProcessNotStarted) {
  ProcessStartInfo start_info;
  std::unique_ptr<Process> process = process_factory_.Create(start_info);
  EXPECT_NOT_OK(process->RunUntilExit());
  EXPECT_EQ(process->ExitCode(), Process::kExitCodeNotStarted);
}

TEST_F(PosixProcessTest, RunSimpleCommandSucceedsAndFails) {
  ProcessStartInfo ok_info;
  ok_info.command = "true";
  std::unique_ptr<Process> ok_proc = process_factory_.Create(ok_info);
  EXPECT_OK(ok_proc->Start());
  EXPECT_OK(ok_proc->RunUntilExit());
  EXPECT_TRUE(ok_proc->HasExited());
  EXPECT_EQ(ok_proc->ExitCode(), 0u);

  ProcessStartInfo fail_info;
  fail_info.command = "exit 42";
  std::unique_ptr<Process> fail_proc = process_factory_.Create(fail_info);
  EXPECT_OK(fail_proc->Start());
  EXPECT_OK(fail_proc->RunUntilExit());
  EXPECT_TRUE(fail_proc->HasExited());
  EXPECT_EQ(fail_proc->ExitCode(), 42u);
}

TEST_F(PosixProcessTest, RunAndReadStdOutAndStdErr) {
  std::string std_out;
  std::string std_err;

  ProcessStartInfo start_info;
  start_info.command = "printf 'hello stdout\\n'; printf 'hello stderr\\n' >&2";
  start_info.stdout_handler = [&std_out](const char* data, size_t) {
    std_out += data;
    return absl::OkStatus();
  };
  start_info.stderr_handler = [&std_err](const char* data, size_t) {
    std_err += data;
    return absl::OkStatus();
  };

  std::unique_ptr<Process> process = process_factory_.Create(start_info);
  EXPECT_OK(process->Start());
  EXPECT_OK(process->RunUntilExit());
  EXPECT_TRUE(process->HasExited());
  EXPECT_EQ(process->ExitCode(), 0u);
  EXPECT_EQ(std_out, "hello stdout\n");
  EXPECT_EQ(std_err, "hello stderr\n");
}

TEST_F(PosixProcessTest, RunWriteStdInAndReadStdOut) {
  std::string std_out;
  std::string input = "Foo\nBar\nFar\n";

  ProcessStartInfo start_info;
  start_info.command = "grep F";
  start_info.redirect_stdin = true;
  start_info.stdout_handler = [&std_out](const char* data, size_t) {
    std_out += data;
    return absl::OkStatus();
  };

  std::unique_ptr<Process> process = process_factory_.Create(start_info);
  EXPECT_OK(process->Start());
  EXPECT_OK(process->WriteToStdIn(input.data(), input.size()));
  process->CloseStdIn();
  EXPECT_OK(process->RunUntilExit());
  EXPECT_TRUE(process->HasExited());
  EXPECT_EQ(process->ExitCode(), 0u);
  EXPECT_EQ(std_out, "Foo\nFar\n");
}

TEST_F(PosixProcessTest, RunUntilAndTerminate) {
  std::atomic<bool> saw_ready{false};

  ProcessStartInfo start_info;
  start_info.command = "echo ready; sleep 30";
  start_info.stdout_handler = [&saw_ready](const char* data, size_t) {
    if (std::string(data).find("ready") != std::string::npos) {
      saw_ready.store(true);
    }
    return absl::OkStatus();
  };

  std::unique_ptr<Process> process = process_factory_.Create(start_info);
  EXPECT_OK(process->Start());
  EXPECT_OK(process->RunUntil([&saw_ready]() { return saw_ready.load(); }));
  EXPECT_TRUE(saw_ready.load());
  EXPECT_FALSE(process->HasExited());
  EXPECT_OK(process->Terminate());
}

TEST_F(PosixProcessTest, StartupDir) {
  std::string std_out;

  ProcessStartInfo start_info;
  start_info.command = "pwd";
  start_info.startup_dir = "/tmp";
  start_info.stdout_handler = [&std_out](const char* data, size_t) {
    std_out += data;
    return absl::OkStatus();
  };

  std::unique_ptr<Process> process = process_factory_.Create(start_info);
  EXPECT_OK(process->Start());
  EXPECT_OK(process->RunUntilExit());
  EXPECT_EQ(process->ExitCode(), 0u);
  EXPECT_EQ(std_out, "/tmp\n");
}

}  // namespace
}  // namespace cdc_ft
