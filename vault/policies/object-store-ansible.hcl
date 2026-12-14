# What Ansible may read: the API keys (for the Kubernetes Secret) and the log
# stack's passwords. Nothing else, and nothing written.
path "secret/data/object-store/api-keys" {
  capabilities = ["read"]
}

path "secret/data/object-store/elk" {
  capabilities = ["read"]
}
