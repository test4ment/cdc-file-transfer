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

#include <cstring>

#include "common/status.h"

namespace cdc_ft {
namespace {

// Try to guess the log level from |str|, e.g. LogLevel::kError if |str| starts
// with "ERROR".
LogLevel GuessLogLevel(const char* str) {
  if (strncmp(str, "ERROR", 5) == 0)
    return LogLevel::kError;
  else if (strncmp(str, "WARNING", 7) == 0)
    return LogLevel::kWarning;
  else if (strncmp(str, "DEBUG", 5) == 0)
    return LogLevel::kDebug;
  else if (strncmp(str, "VERBOSE", 7) == 0)
    return LogLevel::kVerbose;
  return LogLevel::kInfo;
}

}  // namespace

absl::Status LogOutput(const char* name, const char* data, size_t /*size*/,
                       absl::optional<LogLevel> log_level) {
  const char* newline_pos = strpbrk(data, "\r\n");
  while (newline_pos) {
    if (newline_pos > data) {
      LOG_LEVEL(log_level ? *log_level : GuessLogLevel(data), "%s: %s", name,
                std::string(data, newline_pos - data));
    }
    data = newline_pos + 1;
    newline_pos = strpbrk(data, "\r\n");
  }
  // There's always guaranteed to be NULL terminator, even if |size| is 0.
  // Note that the rest here might be an incomplete line, but we print it,
  // anyway, to not risk losing data.
  if (data[0] != 0) {
    LOG_LEVEL(log_level ? *log_level : GuessLogLevel(data), "%s: %s", name,
              data);
  }
  return absl::OkStatus();
}

const std::string& ProcessStartInfo::Name() const {
  return !name.empty() ? name : command;
}

bool ProcessStartInfo::HasFlag(ProcessFlags flag) const {
  return (flags & flag) == flag;
}

Process::Process(const ProcessStartInfo& start_info)
    : start_info_(start_info) {}

Process::~Process() = default;

absl::Status Process::RunUntilExit() {
  return RunUntil([]() { return false; });
}

ProcessFactory::~ProcessFactory() = default;

absl::Status ProcessFactory::Run(const ProcessStartInfo& start_info) {
  std::unique_ptr<Process> process = Create(start_info);

  absl::Status status = process->Start();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to start process '%s'",
                      start_info.Name());
  }

  status = process->RunUntilExit();
  if (!status.ok()) {
    return WrapStatus(status, "Failed to run process '%s'", start_info.Name());
  }

  uint32_t exit_code = process->ExitCode();
  if (exit_code != 0) {
    return MakeStatus("Process '%s' exited with code %u", start_info.Name(),
                      exit_code);
  }

  return absl::OkStatus();
}

}  // namespace cdc_ft
