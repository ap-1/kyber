# Sourced before anything starts the sanitized server: how a report ends a process, as Postgres's own CI sets it.
# Abort on a report: the postmaster then restarts everything, which the checks look for in the log. UBSan's
# reports only print, since Postgres's own code has a few; the checks count those that name Kyber.
export ASAN_OPTIONS="abort_on_error=1:detect_leaks=0:detect_stack_use_after_return=0:print_stacktrace=1:disable_coredump=1:log_path=${KYBER_HUNT_SANITIZER_LOG:-/tmp/kyber-hunt-sanitizer}:symbolize=1"
export UBSAN_OPTIONS="print_stacktrace=1:disable_coredump=1:log_path=${KYBER_HUNT_SANITIZER_LOG:-/tmp/kyber-hunt-sanitizer}"
