# A stand-in for a cloud VPS: Debian with systemd as PID 1 and sshd, so a
# deploy runs exactly as on a real host — over SSH, into /opt/<app>/releases,
# with systemd supervising the service (KEP-0016). Not for production.
FROM debian:bookworm-slim

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      systemd systemd-sysv dbus openssh-server sudo ca-certificates curl procps iproute2 \
 && rm -rf /var/lib/apt/lists/* \
 # Units a container has no use for.
 && rm -f /lib/systemd/system/multi-user.target.wants/* \
          /etc/systemd/system/*.wants/* \
          /lib/systemd/system/local-fs.target.wants/* \
          /lib/systemd/system/sockets.target.wants/*udev* \
          /lib/systemd/system/sockets.target.wants/*initctl* \
          /lib/systemd/system/sysinit.target.wants/systemd-tmpfiles-setup* \
 && systemctl enable ssh

# The account deploys log in as: owns /opt, may manage the app's units.
RUN useradd -m -s /bin/bash deploy \
 && install -d -o deploy -g deploy -m 755 /opt \
 && printf 'deploy ALL=(root) NOPASSWD: /usr/bin/systemctl, /usr/bin/install, /usr/bin/tee /etc/systemd/system/*\n' > /etc/sudoers.d/deploy \
 && chmod 440 /etc/sudoers.d/deploy \
 && sed -i 's/^#\?PasswordAuthentication.*/PasswordAuthentication no/' /etc/ssh/sshd_config

COPY --chown=deploy:deploy authorized_keys /home/deploy/.ssh/authorized_keys
RUN chmod 700 /home/deploy/.ssh && chmod 600 /home/deploy/.ssh/authorized_keys

STOPSIGNAL SIGRTMIN+3
EXPOSE 22 8080
CMD ["/lib/systemd/systemd"]
