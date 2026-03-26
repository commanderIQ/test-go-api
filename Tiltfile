# test-go-api Tiltfile
# Loaded by platform/Tiltfile.data-plane when --test-services is set.

def deploy_test_go_api(opts):
    """Deploy the test Go API service for incident testing."""
    docker_platform = opts.get('docker_platform', 'linux/amd64')
    port_go_api = opts.get('port_go_api', '8101')

    # Build image
    docker_build(
        ref='test-go-api',
        context='../test-go-api',
        dockerfile='../test-go-api/Dockerfile',
        platform=docker_platform,
    )

    # Deploy K8s manifests
    k8s_yaml('../test-go-api/k8s/manifests.yaml')

    k8s_resource(
        'test-go-api',
        port_forwards=[port_go_api + ':8080'],
        labels=['test-workloads'],
        resource_deps=['test-workloads-ns'],
    )
