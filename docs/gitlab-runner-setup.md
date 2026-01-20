# GitLab Runner Setup Guide

## Overview
This document describes how to set up a self-hosted GitLab runner on Ubuntu for the rhetorik-elt-operations CI/CD pipeline.

## Prerequisites
- Ubuntu 24.04 LTS server
- Docker installed
- Sufficient disk space (recommended: 50GB+ for Docker images and build cache)

## Installation Steps

### 1. Install GitLab Runner

```bash
# Download and install GitLab Runner
curl -L "https://packages.gitlab.com/install/repositories/runner/gitlab-runner/script.deb.sh" | sudo bash
sudo apt-get install gitlab-runner
```

### 2. Install Docker

```bash
# Install Docker
sudo apt-get update
sudo apt-get install -y docker.io

# Add gitlab-runner user to docker group
sudo usermod -aG docker gitlab-runner

# Verify Docker is running
sudo systemctl status docker
```

### 3. Register the Runner

```bash
sudo gitlab-runner register
```

When prompted, provide:
- GitLab instance URL: `https://gitlab.economicmodeling.com/`
- Registration token: (obtain from GitLab project Settings > CI/CD > Runners)
- Description: `fusion-runner` (or any descriptive name)
- Tags: `fusion`
- Executor: `docker`
- Default Docker image: `python:3.11`

### 4. Configure Docker Socket Access

Edit the runner configuration:

```bash
sudo nano /etc/gitlab-runner/config.toml
```

Ensure the configuration includes:

```toml
concurrent = 1  # Number of jobs that can run simultaneously (adjust based on server resources)
check_interval = 0
shutdown_timeout = 0

[session_server]
  session_timeout = 1800

[[runners]]
  name = "fusion-runner"
  url = "https://gitlab.economicmodeling.com/"
  token = "YOUR_RUNNER_TOKEN"
  executor = "docker"
  [runners.docker]
    tls_verify = false
    image = "python:3.11"
    privileged = true
    disable_entrypoint_overwrite = false
    oom_kill_disable = false
    disable_cache = false
    volumes = ["/var/run/docker.sock:/var/run/docker.sock", "/cache"]
    shm_size = 0
```

**Critical Configuration:**
- `concurrent = 1` - Maximum number of jobs that can run simultaneously across all runners. Adjust based on server resources:
  - 2 CPU cores, 4GB RAM: `concurrent = 1-2`
  - 4 CPU cores, 8GB RAM: `concurrent = 2-4`
  - 8+ CPU cores, 16GB+ RAM: `concurrent = 4-8`
- `privileged = true` - Required for Docker-in-Docker operations
- `volumes = ["/var/run/docker.sock:/var/run/docker.sock", "/cache"]` - Mounts the host Docker socket into containers

### 5. Enable and Start the Runner

```bash
# Enable GitLab Runner to start on boot
sudo systemctl enable gitlab-runner

# Verify and start the runner
sudo gitlab-runner verify
sudo gitlab-runner stop
sudo pkill -f gitlab-runner
sudo gitlab-runner start
sudo gitlab-runner status

# Verify it's enabled for auto-start
sudo systemctl is-enabled gitlab-runner
```

### 6. Verify Configuration

Check that volumes are properly configured:

```bash
sudo gitlab-runner --debug run 2>&1 | grep -A 2 volumes
```

Expected output:
```
volumes:
- /var/run/docker.sock:/var/run/docker.sock
- /cache
```

## Disk Space Management

### Check Available Space

```bash
df -h /var/lib/docker
```

### Clean Up Docker Resources

Manual cleanup:
```bash
# Remove unused containers, images, and build cache
docker system prune -a --volumes

# Remove old GitLab Runner build cache
docker volume ls | grep runner | awk '{print $2}' | xargs -r docker volume rm
```

#### Automated Cleanup with Cron Job

To automatically clean up Docker resources, set up a cron job:

1. Create a cleanup script:
```bash
sudo nano /usr/local/bin/docker-cleanup.sh
```

2. Add the following content:
```bash
#!/bin/bash
# Docker cleanup script for GitLab Runner

# Log cleanup start
echo "$(date): Starting Docker cleanup" >> /var/log/docker-cleanup.log

# Prune Docker system (removes unused containers, networks, images)
# --force flag skips confirmation prompt
# Keep images from last 24 hours with --filter
docker system prune --force --filter "until=24h" >> /var/log/docker-cleanup.log 2>&1

# Optional: Remove old GitLab Runner build cache volumes
# Uncomment if you want to remove all runner-related volumes
# docker volume ls | grep runner | awk '{print $2}' | xargs -r docker volume rm >> /var/log/docker-cleanup.log 2>&1

echo "$(date): Docker cleanup completed" >> /var/log/docker-cleanup.log
```

3. Make the script executable:
```bash
sudo chmod +x /usr/local/bin/docker-cleanup.sh
```

4. Create the log file:
```bash
sudo touch /var/log/docker-cleanup.log
sudo chmod 644 /var/log/docker-cleanup.log
```

5. Add to crontab (runs daily at 2 AM):
```bash
sudo crontab -e
```

Add this line:
```
0 2 * * * /usr/local/bin/docker-cleanup.sh
```

Or for weekly cleanup (Sunday at 2 AM):
```
0 2 * * 0 /usr/local/bin/docker-cleanup.sh
```

6. Verify the cron job is scheduled:
```bash
sudo crontab -l
```

7. Check cleanup logs:
```bash
tail -f /var/log/docker-cleanup.log
```

**Note**: Adjust the `--filter "until=24h"` parameter based on your needs. This keeps images used in the last 24 hours, which is useful if you have frequently-running pipelines.

### Increase Disk Space (AWS EC2)

If running on AWS EC2, you can expand the EBS volume:

1. In AWS Console, select the EC2 instance
2. Go to Storage > Volumes
3. Modify the volume size (e.g., increase to 50GB)
4. SSH into the instance and resize the filesystem:

```bash
# For ext4 filesystem
sudo growpart /dev/xvda 1  # Adjust device name as needed
sudo resize2fs /dev/xvda1

# For xfs filesystem
sudo xfs_growfs /
```

## Troubleshooting

### Runner Not Picking Up Jobs

```bash
# Check runner status
sudo gitlab-runner status

# Check logs
sudo journalctl -u gitlab-runner -f
```

### Docker Socket Not Available

Verify the socket is accessible:

```bash
sudo -u gitlab-runner -H sh -c "test -S /var/run/docker.sock && echo 'Socket accessible' || echo 'Socket NOT accessible'"
```

### Permission Issues

Ensure gitlab-runner user has Docker access:

```bash
sudo usermod -aG docker gitlab-runner
sudo systemctl restart gitlab-runner
```

## Security Considerations

- The runner has access to the host Docker daemon, which provides elevated privileges
- Keep the runner updated: `sudo apt-get update && sudo apt-get upgrade gitlab-runner`
- Restrict runner to specific projects using tags and protected runners
- Monitor disk usage to prevent DoS from build cache

## Maintenance

### Regular Tasks

1. **Weekly**: Check disk space and clean up Docker resources
2. **Monthly**: Update GitLab Runner version
3. **As Needed**: Clear build cache if disk space is low

### Updating GitLab Runner

```bash
sudo apt-get update
sudo apt-get install gitlab-runner
sudo gitlab-runner restart
```

### Automated Docker Cache Cleanup

Set up a cron job to automatically clean Docker cache periodically:

```bash
# Edit crontab
sudo crontab -e

# Add this line to run cleanup every Sunday at 2 AM
0 2 * * 0 docker system prune -af --volumes --filter "until=24h" >> /var/log/docker-cleanup.log 2>&1

# Or for a more aggressive cleanup (removes everything unused):
0 2 * * 0 docker system prune -af --volumes >> /var/log/docker-cleanup.log 2>&1
```

**Explanation:**
- `0 2 * * 0` - Runs at 2:00 AM every Sunday
- `-af` - Automatic yes, removes all unused data
- `--volumes` - Also removes unused volumes
- `--filter "until=24h"` - Only removes items older than 24 hours (safer option)
- `>> /var/log/docker-cleanup.log 2>&1` - Logs output

**Alternative schedules:**
```bash
# Daily at 3 AM
0 3 * * * docker system prune -af --volumes --filter "until=24h"

# Every 12 hours
0 */12 * * * docker system prune -af --volumes --filter "until=24h"

# Weekly on Sunday at 2 AM (recommended)
0 2 * * 0 docker system prune -af --volumes --filter "until=24h"
```

View cleanup logs:
```bash
sudo tail -f /var/log/docker-cleanup.log
```

## Related Documentation

- [GitLab Runner Official Docs](https://docs.gitlab.com/runner/)
- [Docker Executor Configuration](https://docs.gitlab.com/runner/executors/docker.html)
- Main CI/CD pipeline configuration: `.gitlab-ci.yml`