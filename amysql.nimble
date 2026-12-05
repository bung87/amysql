# Package

version       = "0.8.0"
author        = "bung87"
description   = "Async MySQL Connector write in pure Nim."
license       = "MIT"
srcDir        = """src"""
skipDirs      = @["tests"]

task docs,"a":
  exec "nim doc --project src/amysql.nim"
  exec "cp src/htmldocs/amysql.html src/htmldocs/index.html"

task ghpage,"gh page":
  cd "src/htmldocs" 
  exec "git init"
  exec "git add ."
  exec "git config user.name \"bung87\""
  exec "git config user.email \"crc32@qq.com\""
  exec "git commit -m \"docs(docs): update gh-pages\""
  let url = "\"https://bung87@github.com/bung87/amysql.git\""
  exec "git push --force --quiet " & url & " master:gh-pages"


# Dependencies
requires "nim >= 1.3.1" # await inside template needs
requires "nimcrypto"
requires "regex >= 0.20.2" # effectsOf compatibility with Nim 2.2
requires "urlly"
when (NimMajor, NimMinor) >= (2, 0):
  requires "db_connector"

feature "chronos":
  requires "chronos"

feature "compression":
  requires "zstd"

feature "dev":
  requires "unittest2"
  requires "chronos"
  requires "zstd"