# What Jenkins may read: the Docker Hub login, to push the images. Nothing else.
path "secret/data/object-store/dockerhub" {
  capabilities = ["read"]
}
