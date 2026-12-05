when defined(ChronosAsync):
  const AsyncBackend* = "chronos"
else:
  const AsyncBackend* {.strdefine.} = "asyncdispatch"

static:
  doAssert AsyncBackend in ["asyncdispatch", "chronos"],
    "AsyncBackend must be either 'asyncdispatch' or 'chronos'"
