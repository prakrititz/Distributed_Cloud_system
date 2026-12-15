"""The upload scanner: a separate service that reads a file's bytes and says
whether it is clean, infected (a YARA rule matched) or sensitive (it holds
leaked secrets). It keeps nothing and needs no credentials."""
