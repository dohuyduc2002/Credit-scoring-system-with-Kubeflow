// Multibranch pipeline: every branch is tested; main also builds, scans, trains and releases.
// Controller: infra/jenkins/Dockerfile.controller. Credentials:
//   dockerhub-creds      username and access token for docker.io/microwave1005
//   platform-kubeconfig  secret file, kubeconfig of the deployer account
pipeline {
    agent none

    options {
        timestamps()
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '20'))
    }

    parameters {
        string(name: 'SNAPSHOT_URI', defaultValue: '',
               description: 'Training snapshot (s3://...). Empty: no training and no promotion.')
        string(name: 'CANARY_SECONDS', defaultValue: '600',
               description: 'How long the canary takes traffic before the error check.')
    }

    environment {
        CI_IMAGE = 'docker.io/microwave1005/credit-jenkins-agent:1.0.0'
    }

    stages {
        stage('Prepare') {
            agent any
            steps {
                script {
                    // The CI container needs the socket's group to talk to the Docker daemon.
                    env.DOCKER_GID = sh(script: 'stat -c %g /var/run/docker.sock',
                                        returnStdout: true).trim()
                }
            }
        }

        stage('CI') {
            agent {
                docker {
                    image "${env.CI_IMAGE}"
                    args "-v /var/run/docker.sock:/var/run/docker.sock --group-add ${env.DOCKER_GID}"
                }
            }
            stages {
                stage('Detect changes') {
                    steps {
                        sh 'git submodule update --init infra/kubeflow/manifests'
                        sh '''
                            mkdir -p .ci
                            uv run --no-project python infra/jenkins/changed.py \
                                --base "${GIT_PREVIOUS_SUCCESSFUL_COMMIT:-}" > .ci/plan.json
                        '''
                        script {
                            def pick = { key ->
                                sh(script: 'uv run --no-project python -c "import json; ' +
                                           "print(*json.load(open('.ci/plan.json'))['${key}'])\"",
                                   returnStdout: true).trim()
                            }
                            env.COMPONENTS = pick('components')
                            env.IMAGES = pick('images')
                        }
                    }
                }

                stage('Lint') {
                    steps { sh 'make lint' }
                }

                stage('Test') {
                    steps {
                        script {
                            for (component in env.COMPONENTS.tokenize()) {
                                sh "make test-${component}"
                            }
                        }
                    }
                }

                stage('dbt parse') {
                    steps { sh 'make dbt-parse' }
                }

                stage('Validate manifests') {
                    steps { sh 'make validate' }
                }

                stage('Build images') {
                    when { allOf { branch 'main'; expression { env.IMAGES } } }
                    environment { DOCKER_CONFIG = "${env.WORKSPACE}/.ci/docker" }
                    steps {
                        withCredentials([usernamePassword(credentialsId: 'dockerhub-creds',
                                usernameVariable: 'DOCKER_USER', passwordVariable: 'DOCKER_PASSWORD')]) {
                            // Single quotes: the shell expands the secrets, Groovy never sees them.
                            sh 'echo "$DOCKER_PASSWORD" | docker login -u "$DOCKER_USER" --password-stdin'
                        }
                        sh 'docker buildx create --name "ci-$BUILD_NUMBER" --use'
                        sh 'uv run --no-project python infra/jenkins/release.py build --tag "$GIT_COMMIT" $IMAGES'
                    }
                    post {
                        cleanup { sh 'docker buildx rm "ci-$BUILD_NUMBER" || true' }
                    }
                }

                stage('Scan images') {
                    when { allOf { branch 'main'; expression { env.IMAGES } } }
                    environment { DOCKER_CONFIG = "${env.WORKSPACE}/.ci/docker" }
                    steps {
                        sh '''
                            for reference in $(uv run --no-project python -c \
                                    "import json; print(*json.load(open('.ci/images.json')).values())"); do
                                trivy image --exit-code 1 --severity CRITICAL --ignore-unfixed "$reference"
                            done
                        '''
                    }
                    post {
                        cleanup { sh 'docker logout || true' }
                    }
                }

                stage('Train') {
                    when { allOf { branch 'main'; expression { params.SNAPSHOT_URI } } }
                    steps {
                        withCredentials([file(credentialsId: 'platform-kubeconfig',
                                              variable: 'KUBECONFIG')]) {
                            sh 'uv run --no-project python infra/jenkins/release.py train --snapshot-uri "$SNAPSHOT_URI"'
                        }
                    }
                }

                stage('Keep results') {
                    when { branch 'main' }
                    steps { stash name: 'images', includes: '.ci/images.json', allowEmpty: true }
                }
            }
        }

        stage('Approval') {
            when {
                beforeInput true
                allOf {
                    branch 'main'
                    expression { params.SNAPSHOT_URI || env.IMAGES =~ /credit-(scorer|api)/ }
                }
            }
            // No agent: waiting for a person does not hold an executor.
            input { message 'Canary, promote and roll out to the cluster?' }
            steps { echo 'Release approved.' }
        }

        stage('Release') {
            when {
                beforeAgent true
                allOf {
                    branch 'main'
                    expression { params.SNAPSHOT_URI || env.IMAGES =~ /credit-(scorer|api)/ }
                }
            }
            agent {
                docker { image "${env.CI_IMAGE}" }
            }
            steps {
                unstash 'images'
                withCredentials([file(credentialsId: 'platform-kubeconfig', variable: 'KUBECONFIG')]) {
                    // release.py rolls serving and the champion alias back if any step fails.
                    sh '''
                        uv run --no-project python infra/jenkins/release.py deploy \
                            --release-id "build-$BUILD_NUMBER" \
                            --canary-seconds "$CANARY_SECONDS" \
                            ${SNAPSHOT_URI:+--promote --snapshot-uri "$SNAPSHOT_URI"}
                    '''
                }
            }
        }
    }
}
