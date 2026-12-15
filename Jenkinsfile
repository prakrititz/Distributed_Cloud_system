// The object store's pipeline. Every push to the spe branch (GitHub webhook)
// is checked, built, scanned, pushed to Docker Hub and deployed to minikube:
//
//   Checkout -> Secret scan -> Static checks (bandit, hadolint, ansible-lint,
//   pip-audit) -> Unit tests -> Cluster tests -> Build images -> Image scan
//   (Trivy) -> Push -> Deploy (Ansible; rolled back if it fails) -> Chaos gate
//   (a worker crashed and kept down 20 s under the new version; rolled back if
//   data is lost)
//
// Any gate that fails stops the build before anything is pushed or deployed.
// After the deploy, the chaos gate decides whether the new version stays:
// if it fails, every workload goes back with `kubectl rollout undo`. Deploys,
// gate results and rollbacks are marked on the Kibana dashboards.
//
// "Build with Parameters" > ROLLBACK_DRILL makes the gate fail on purpose
// (it kills both copies of a chunk), to show the rollback.
// Every tool runs in a container pinned to a version, so the build needs only
// Docker and Ansible on this machine. Reports are archived with each build.
//
// Credentials (Manage Jenkins > Credentials):
//   vault-approle-jenkins  Vault App Role Credential: Jenkins' login to
//                          HashiCorp Vault, which holds the Docker Hub login
//   ansible-vault-pass     secret file: the Ansible Vault password
pipeline {
    agent any

    triggers {
        githubPush()
    }

    parameters {
        booleanParam(name: 'ROLLBACK_DRILL', defaultValue: false,
                     description: 'Make the chaos gate fail on purpose (both copies of a chunk are killed), to show the automatic rollback')
    }

    options {
        disableConcurrentBuilds()        // one deploy at a time
        skipDefaultCheckout()            // done in the Checkout stage, visibly
        timeout(time: 45, unit: 'MINUTES')
        buildDiscarder(logRotator(numToKeepStr: '20'))
        timestamps()
    }

    environment {
        REGISTRY       = 'anshgupta0310'
        PY_IMAGE       = 'python:3.11-slim'
        LINT_IMAGE     = 'python:3.12-slim'
        GITLEAKS_IMAGE = 'zricethezav/gitleaks:v8.30.1'
        HADOLINT_IMAGE = 'hadolint/hadolint:v2.16.1-alpine'
        TRIVY_IMAGE    = 'aquasec/trivy:0.77.0'
        BANDIT_VERSION    = '1.9.4'
        PIP_AUDIT_VERSION = '2.10.1'
        ANSIBLE_LINT_VERSION = '26.11.1'
        // Tools run as the Jenkins user, so whatever they write into the
        // workspace stays Jenkins' own; their downloads are cached between builds.
        CACHE = "${env.JENKINS_HOME}/.cache/object-store-ci"
        ANSIBLE_FORCE_COLOR = '0'
    }

    stages {
        stage('Checkout') {
            steps {
                script {
                    // an explicit checkout does not set GIT_COMMIT by itself
                    env.GIT_COMMIT = checkout(scm).GIT_COMMIT
                    env.AS_ME = sh(script: 'echo "$(id -u):$(id -g)"', returnStdout: true).trim()
                    env.DOCKER_GID = sh(script: 'stat -c %g /var/run/docker.sock', returnStdout: true).trim()
                    env.SHORT_COMMIT = env.GIT_COMMIT.take(7)
                    env.IMAGE_TAG = "${env.BUILD_NUMBER}-${env.SHORT_COMMIT}"
                    currentBuild.description = "${env.IMAGE_TAG}"
                }
                sh '''
                    rm -rf reports && mkdir -p reports "$CACHE/pip" "$CACHE/trivy"
                    git log -1 --format='%h %an: %s'
                    echo "This build's images will be tagged $IMAGE_TAG"
                '''
            }
        }

        stage('Secret scan') {
            steps {
                // every commit of the branch, not only the newest files
                sh '''
                    docker run --rm -u "$AS_ME" -v "$WORKSPACE":/repo "$GITLEAKS_IMAGE" \
                        git /repo --config /repo/.gitleaks.toml --redact --no-banner \
                        --report-format json --report-path /repo/reports/gitleaks.json
                '''
            }
        }

        stage('Static checks') {
            parallel {
                stage('Python security (bandit)') {
                    steps {
                        // medium and high severity fail the build
                        sh '''
                            docker run --rm -u "$AS_ME" -e HOME=/tmp -e PIP_CACHE_DIR=/pip-cache -v "$CACHE/pip":/pip-cache \
                                -v "$WORKSPACE":/src -w /src "$PY_IMAGE" sh -c '
                                    pip install --quiet --user --disable-pip-version-check --no-warn-script-location "bandit==$0" &&
                                    python -m bandit -r . -x ./tests,./.deploy,./reports -ll -f txt -o reports/bandit.txt
                                    rc=$?; cat reports/bandit.txt; exit $rc' "$BANDIT_VERSION"
                        '''
                    }
                }
                stage('Dockerfiles (hadolint)') {
                    steps {
                        // warnings and errors fail the build
                        sh '''
                            rc=0
                            for f in Dockerfile.controller Dockerfile.worker Dockerfile.client Dockerfile.web Dockerfile.scanner; do
                                echo "== $f" | tee -a reports/hadolint.txt
                                docker run --rm -i "$HADOLINT_IMAGE" hadolint --no-color --failure-threshold warning - < "$f" \
                                    | tee -a reports/hadolint.txt || rc=1
                            done
                            exit $rc
                        '''
                    }
                }
                stage('Ansible (ansible-lint)') {
                    steps {
                        sh '''
                            docker run --rm -u "$AS_ME" -e HOME=/tmp -e PIP_CACHE_DIR=/pip-cache -v "$CACHE/pip":/pip-cache \
                                -v "$WORKSPACE":/src:ro "$LINT_IMAGE" sh -c '
                                    pip install --quiet --user --disable-pip-version-check --no-warn-script-location "ansible-lint==$0" &&
                                    export PATH="$HOME/.local/bin:$PATH" &&
                                    cp -r /src/ansible /tmp/ansible && cd /tmp/ansible &&
                                    # no response cache: Galaxy once answered in a way that
                                    # broke it mid-run; and one retry for a passing outage
                                    { ansible-galaxy collection install --no-cache --upgrade -r requirements.yml >/dev/null ||
                                      { sleep 10; ansible-galaxy collection install --no-cache --upgrade -r requirements.yml >/dev/null; }; } &&
                                    ansible-lint --nocolor' "$ANSIBLE_LINT_VERSION"
                        '''
                    }
                }
                stage('Dependencies (pip-audit)') {
                    steps {
                        // a known vulnerability in any pinned package fails the build
                        sh '''
                            docker run --rm -u "$AS_ME" -e HOME=/tmp -e PIP_CACHE_DIR=/pip-cache -v "$CACHE/pip":/pip-cache \
                                -v "$WORKSPACE":/src -w /src "$PY_IMAGE" sh -c '
                                    pip install --quiet --user --disable-pip-version-check --no-warn-script-location "pip-audit==$0" &&
                                    python -m pip_audit --progress-spinner off --desc on \
                                        -r requirements.txt -r dashboard/requirements.txt -r scanner/requirements.txt \
                                        -f json -o reports/pip-audit.json
                                    rc=$?
                                    python -m pip_audit --progress-spinner off \
                                        -r requirements.txt -r dashboard/requirements.txt -r scanner/requirements.txt || true
                                    exit $rc' "$PIP_AUDIT_VERSION"
                        '''
                    }
                }
            }
        }

        stage('Unit tests') {
            steps {
                sh 'scripts/ci-test.sh "not cluster" reports/junit-unit.xml'
            }
        }

        stage('Cluster tests') {
            steps {
                // real worker and controller processes on local ports
                sh 'scripts/ci-test.sh "cluster" reports/junit-cluster.xml'
            }
        }

        stage('Build images') {
            steps {
                // the newest base images, so their security fixes are in
                sh '''
                    PULL_BASE=1 scripts/build-images.sh | tee reports/build.txt
                    built=$(tail -n 1 reports/build.txt)
                    [ "$built" = "IMAGE_TAG=$IMAGE_TAG" ] || { echo "built $built, expected $IMAGE_TAG"; exit 1; }
                '''
            }
        }

        stage('Image scan (Trivy)') {
            steps {
                // CRITICAL vulnerabilities that have a fix fail the build;
                // the HIGH ones are reported
                sh '''
                    trivy() {
                        docker run --rm -u "$AS_ME" --group-add "$DOCKER_GID" -e HOME=/tmp \
                            -v /var/run/docker.sock:/var/run/docker.sock -v "$CACHE/trivy":/cache \
                            -v "$WORKSPACE/reports":/reports "$TRIVY_IMAGE" image --cache-dir /cache \
                            --scanners vuln --ignore-unfixed --no-progress "$@" "$ref"
                    }
                    rc=0
                    for image in controller worker client web scanner; do
                        ref="$REGISTRY/object-store-$image:$IMAGE_TAG"
                        trivy --severity HIGH,CRITICAL --format table --output "/reports/trivy-$image.txt"
                        echo "== $ref"
                        trivy --skip-db-update --severity CRITICAL --exit-code 1 || rc=1
                    done
                    exit $rc
                '''
            }
        }

        stage('Push') {
            steps {
                // exactly the images that were scanned. The Docker Hub login
                // comes from HashiCorp Vault, read with Jenkins' own AppRole
                // (it may read this and nothing else), and is kept for this
                // step only, never in Jenkins' home; the plugin masks it in
                // the log
                withVault(configuration: [vaultUrl: 'http://127.0.0.1:8200',
                                          vaultCredentialId: 'vault-approle-jenkins',
                                          engineVersion: 2,
                                          failIfNotFound: true],
                          vaultSecrets: [[path: 'secret/object-store/dockerhub', engineVersion: 2,
                                          secretValues: [[envVar: 'DOCKERHUB_USER', vaultKey: 'username'],
                                                         [envVar: 'DOCKERHUB_TOKEN', vaultKey: 'token']]]]) {
                    sh '''
                        export DOCKER_CONFIG="$WORKSPACE@tmp/docker"
                        trap 'docker logout >/dev/null 2>&1; rm -rf "$DOCKER_CONFIG"' EXIT
                        echo "$DOCKERHUB_TOKEN" | docker login -u "$DOCKERHUB_USER" --password-stdin
                        scripts/build-images.sh --push-only
                    '''
                }
            }
        }

        stage('Deploy') {
            steps {
                withCredentials([file(credentialsId: 'ansible-vault-pass', variable: 'VAULT_PASS')]) {
                    // the role writes the version running now to
                    // .deploy/rollback-tag before it changes anything
                    sh '''
                        rm -f .deploy/rollback-tag .deploy/deployed.json
                        cd ansible
                        ansible-playbook deploy.yml -e image_tag="$IMAGE_TAG" --vault-password-file "$VAULT_PASS"
                    '''
                }
            }
            post {
                failure {
                    withCredentials([file(credentialsId: 'ansible-vault-pass', variable: 'VAULT_PASS')]) {
                        sh '''
                            previous=$(cat .deploy/rollback-tag 2>/dev/null || true)
                            if [ -n "$previous" ] && [ "$previous" != "$IMAGE_TAG" ]; then
                                echo "Deploy of $IMAGE_TAG failed: rolling back to $previous"
                                cd ansible
                                ansible-playbook deploy.yml -e image_tag="$previous" -e rolled_back_from="$IMAGE_TAG" \
                                    --vault-password-file "$VAULT_PASS"
                            else
                                echo "Deploy of $IMAGE_TAG failed; nothing was replaced, nothing to roll back"
                            fi
                        '''
                    }
                }
            }
        }

        stage('Chaos gate') {
            environment {
                CHAOS_DRILL = "${params.ROLLBACK_DRILL == true}"
            }
            steps {
                withCredentials([file(credentialsId: 'ansible-vault-pass', variable: 'VAULT_PASS')]) {
                    // upload a file, crash a worker that holds some of it and
                    // keep it down for 20 s, checking every byte meanwhile, then
                    // bring it back and check both copies are there
                    // (scripts/chaos_gate.py); report: reports/chaos.json
                    sh '''
                        cd ansible
                        ansible-playbook chaos-gate.yml -e chaos_drill="$CHAOS_DRILL" --vault-password-file "$VAULT_PASS"
                    '''
                }
            }
            post {
                failure {
                    withCredentials([file(credentialsId: 'ansible-vault-pass', variable: 'VAULT_PASS')]) {
                        // the version before this one comes back, revision by
                        // revision; the build stays failed
                        sh '''
                            echo "The chaos gate failed for $IMAGE_TAG: rolling back"
                            cd ansible
                            ansible-playbook rollback.yml --vault-password-file "$VAULT_PASS"
                        '''
                    }
                }
            }
        }
    }

    post {
        always {
            junit allowEmptyResults: true, testResults: 'reports/junit-*.xml'
            archiveArtifacts allowEmptyArchive: true, artifacts: 'reports/**, .deploy/deployed.json'
            // keep only this build's images (and latest) on this machine
            sh '''
                if [ -n "${IMAGE_TAG:-}" ]; then
                    docker images --format '{{.Repository}}:{{.Tag}}' \
                        | grep "^$REGISTRY/object-store-" \
                        | grep -v -e ":$IMAGE_TAG\\$" -e ':latest$' \
                        | xargs -r docker rmi >/dev/null 2>&1 || true
                fi
                docker image prune -f >/dev/null || true
            '''
        }
        success {
            echo "${env.IMAGE_TAG} is live and passed the chaos gate. Refresh the web page to see it."
        }
    }
}
