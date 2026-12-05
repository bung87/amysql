import unittest2
import os
import amysql
when AsyncBackend == "chronos":
  import chronos
else:
  import asyncdispatch
import unittest2
import net

const database_name = "test"
const port: int = 3306
const host_name = "127.0.0.1"
const ssl: bool = false

suite "test connection auth methods":
  test "caching_sha2":
    if getEnv("USE_SHA2") == "true": 
      let conn = waitFor open(host_name,"sha2user","123456")
      waitFor conn.close()