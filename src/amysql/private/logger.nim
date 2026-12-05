{.used.}
import logging
export logging

var consoleLog = newConsoleLogger()
addHandler(consoleLog)
when defined(release):  setLogFilter(lvlInfo)

proc debugNoRaise*(args: varargs[string, `$`]) =
  try:
    debug(args)
  except Exception:
    discard