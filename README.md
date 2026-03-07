# Hypsh

Like `ssh -D`, but with HTTP CONNECT support and better reconnection behaviour.

## Usage

Fill in a config file:

```yaml
proxy:
  http:
    listen: <IP>:<PORT>
  socks5:
    listen: <IP>:<PORT>
  #connect_timeout: 10s
  #request_timeout: 10s
  #buffer_size: 8K
ssh:
  user: <USER>
  # Your private key
  identity_file: <PATH>
  server: <HOST>[:<PORT>]
  # Recommended for server verification
  #server_public_key_file: <PATH>
  # [Re]connection retries
  #backoff:
    #min_delay: 1s
    #max_delay: 10s
    #factor: 2.0
  # Send keepalive messages when the connection is idle
  #keepalive:
    #internal: 5s
    #threshold: 3
```

Build

```
# cargo build --release
```

and run

```
# hypsh -c my.conf
```

When running from systemd, consider using `--log-format=systemd` option.