# Vault's server settings (vault/docker-compose.yml).
storage "file" {
  path = "/vault/file"
}

# Plain HTTP: the port is published on 127.0.0.1 only (docker-compose.yml).
listener "tcp" {
  address     = "0.0.0.0:8200"
  tls_disable = true
}

api_addr      = "http://127.0.0.1:8200"
ui            = true
disable_mlock = true   # the container has no IPC_LOCK; it runs without swap anyway
