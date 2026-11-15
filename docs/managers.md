# Managers

Every manager presents the same interface so that code can be abstracted from the chosen storage backend. This interface is outlined [here](reference/manager.md).

<p role="list-header">There are three ways to use a manager:</p>
1. Use the stateless interface using manager prefix and parameters;
1. Initialise the manager directly by importing the manager or using the `stow.find` method;
1. By _connecting_ to the manager using the `stow.connect` method.

`stow.connect` will cache created managers so as to avoid re-initialising a connection. Having multiple managers may lead to having conflicting versions of the manager's files/directories. **As a result it is the recommended method for creating a specific manager object.**

Each `Manager` will need to be configured and they will have their own configuration. This configuration can be passed either in the `__init__` for the `Manager` or via its url encoded string. A url encoded string holds the protocol for the manager and its parameters, each manager will have a different method for how these are to be passed.

Any `Manager` can create a `SubManager` that wraps a sub-directory in the interface of the `Manager`. This `SubManager` can then behave like a fully implemented manager, with its own `Files` and `Directories`. `SubManagers` use the concrete manager to fulfill its operations and will update the concrete `Manager` with changes.

Managers | import path | protocol
--- | --- | ---
[Filesystem](#local-filesystem) | stow.managers.FS |
[AWS S3](#amazon-s3) | stow.managers.S3 | _s3_
[SFTP](#sftp) | stow.managers.sftp.SFTP | _sftp_
[SSH](#ssh) | stow.managers.ssh.SSH | _ssh_

```python
fs = stow.connect(manager_name="FS", path="~/Documents")
s3 = stow.connect(manager_name="S3", bucket="bucket-name")  # Assuming aws creds are installed - else pass them

s3 = stow.managers.Amazon(
    "bucket-name"
    aws_access_key_id = "***",
    aws_secret_access_key = "***",
    region_name = "***"
)

stow.ls("/home/user")
stow.ls("s3://example-bucket")
```

## Local filesystem

```python
import stow
from stow.managers import FS

stow.ls("/home/kieran")

fs = stow.connect(manager_name="fs", path="/home/kieran")
fs.ls()

fs = FS(path="/home/kieran/Downloads")
fs.ls()  # Lists top level of the manager which is the downloads
```

The file system manager is responsible for handling artefacts on the local file system. Using and handling compatibility issues of the `os.path` package. The `Manager` takes a _path_ which is to act as the root, operations and paths will be relative to this location.

!!! Note
    The stateless interface will initialise the `Manager` at the root of the filesystem. This allows all absolute paths to work as expected.

# TODO

For windows users, stow will automatically resolve the issues of filename lengths being too long.

## Amazon S3

```python
import stow
from stow.managers import S3

stow.ls("s3://bucket-name/data")

s3 = stow.connect(manager_name="s3", bucket="bucket-name")
s3.ls()

s3 = stow.managers.Amazon(
    bucket="bucket-name"
    aws_access_key_id = "***",
    aws_secret_access_key = "***",
    region_name = "***",
    # storage_class = 'STANDARD'
)
s3.ls()

s3ReducedRedundancy = stow.managers.Amazon(bucket='bucket-name', storage_class='REDUCED_REDUNDANCY')
```

Creates a connection to a s3 bucket with the credentials that are provided. If no credentials are provided during initialisation, credentials will be loaded as per [amazon's documentation](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-quickstart.html){target=_blank}

```python
"s3://{bucket}{path}?{{parameters}}"
```

Key | Required | Value
--- | --- | ---
bucket | yes | The bucket name
path | yes | The artefact path in the bucket
aws_access_key_id | no | The IAM user access key to perform the connection with
aws_secret_access_key | no | The IAM user secret access key to perform the connection with
region_name | no | The region for the connection to use.
storage_class | no | The storage class to put objects into s3.

### Storage classes

```python
stow.managers.Amazon.StorageClass.STANDARD
```

Storage class | arg string | Designed for | Durability (designed for) | Availability (designed for) | Min storage duration
--- | --- | --- | --- | --- | ---
S3 Standard | STANDARD | Frequently accessed data | 100.00% | 99.99% | None
S3 Standard-IA | STANDARD_IA | Long-lived,  infrequently accessed data | 100.00% | 99.90% | 30 days
S3 Intelligent-Tiering | INTELLIGENT_TIERING | Long-lived data with changing or unknown access patterns | 100.00% | 99.90% | 30 days
S3 One Zone-IA | ONEZONE_IA | Long-lived, infrequently accessed |  non-critical data" | 100.00% | 99.50% | 30 days
S3 Glacier | GLACIER | Long-term data archiving with retrieval times ranging from minutes to hours | 100.00% | 99.99% (after you restore objects) | 90 days
S3 Glacier Deep Archive | DEEP_ARCHIVE | Archiving rarely accessed data with a default retrieval time of 12 hours | 100.00% | 99.99% (after you restore objects) | 180 days
RRS (not recommended) | REDUCED_REDUNDANCY | Frequently accessed, non-critical data | 99.99% | 99.99% | None

You can configure how stow will write new object's storage class into a bucket by setting the `storage_class` argument. Accessible via the init or the url encoded string. More information on how storage classes affect object storage can be found at [amazon's documentation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-class-intro.html){target=_blank}

### Additional Considerations

- s3 objects do not have a `created_time`, so an `Artefact's` created time will always equal the modified time of the object.
- Communication with the bucket uses all default values storage parameters. Options to set the encryption, ACL and other parameters will be coming soon when a strategy for displaying/accessing this information is fleshed out.

## SFTP

Manage the filesystem of a remote machine over SFTP, the file transfer subsystem of SSH. Install with `pip install "stow[sftp]"`.

```python
from stow.managers.sftp import SFTP

sftp = SFTP("example.com", username="kieran", key_filename="~/.ssh/id_ed25519")
sftp = stow.connect("sftp", host="example.com", path="/srv/data")  # Paths relative to /srv/data

sftp.ls()  # The user's home directory
sftp.put("local/directory", "/srv/data/directory")

stow.ls("sftp://kieran@example.com/home/kieran")
```

Anything not passed is read from your OpenSSH config (`~/.ssh/config`) for the host, so a configured host alias works
as the `host` - including its `HostName`, `Port`, `User`, `IdentityFile`, `UserKnownHostsFile` and `ProxyCommand`.
Authentication tries `pkey`, `key_filename`, the SSH agent, keys in `~/.ssh` and then `password`.

Host keys are checked against your `known_hosts`. **An unknown host is rejected by default** - pass
`host_key_policy="auto_add"` to trust a host on first use, or add it with `ssh-keyscan`.

Without a `path`, manager paths are the remote machine's absolute paths and the default directory is the user's home.
With a `path`, every manager path is relative to it and `..` cannot climb above it.

```python
"sftp://{username}:{password}@{host}:{port}{path}?{parameters}"
"sftp://kieran@example.com/home/kieran/file.txt"
"sftp://kieran@example.com:2222/data?key_filename=/keys/id_rsa&host_key_policy=auto_add"
```

Key | Required | Value
--- | --- | ---
host | yes | Hostname, IP address or ssh config alias
path | no | Remote directory manager paths are relative to (default: remote absolute paths)
port | no | SSH port (default 22)
username | no | The user to log in as
password | no | The user's password (kept in the manager's config, so in pickles of it)
key_filename | no | Path (or list of paths) to private keys
passphrase | no | Passphrase for the private key
pkey | no | A loaded `paramiko.PKey` (not part of the config, so not pickled)
allow_agent / look_for_keys | no | Use the SSH agent / default keys in `~/.ssh` (default true)
known_hosts | no | An extra known hosts file to check host keys against
host_key_policy | no | `reject` (default), `warn` or `auto_add` for unknown hosts
timeout | no | Seconds for connecting and each request (default 30)
max_sessions | no | SFTP sessions opened over the connection for parallel transfers (default 8 - OpenSSH allows 10)
ssh_config | no | An ssh config file to read instead of `~/.ssh/config`, or `False` to read none

### Additional Considerations

- Transfers of directories run in parallel over a pool of SFTP sessions on one SSH connection. A dropped connection is
  reopened on the next operation.
- SFTP can't copy on the server, so `cp` (and `mv` between machines) streams the data through the client. `mv` on the
  same machine is a rename.
- Digests (MD5, SHA1, SHA256, CRC32) are computed by reading the file.
- Tags and metadata aren't supported, nor are hard links. SFTP doesn't report a created time.

## SSH

```python
from stow.managers.ssh import SSH

ssh = SSH("example.com", username="kieran")
stow.cp("ssh://kieran@example.com/srv/data", "ssh://kieran@example.com/srv/backup")  # Runs `cp` on the server
```

The `SSH` manager is the [SFTP](#sftp) manager - it takes the same arguments and transfers files the same way - plus
POSIX shell commands for work SFTP would otherwise stream through the client:

- copies on the same machine run `cp -pR` (unless new modified/accessed times are given),
- deletes run `rm -rf`, many paths per command,
- MD5, SHA1 and SHA256 digests run `md5sum`, `sha1sum` and `sha256sum`.

Every argument is shell quoted, and a command that fails raises `stow.managers.ssh.CommandError` with its stderr. If the
server doesn't permit commands (an SFTP-only account) or lacks a tool, the manager logs a warning once and does that
work over SFTP instead. Pass `shell_commands=False` (`?shell_commands=false` in a url) to never run commands.

## Google Drive

### Credentials

To setup the default credentials for google drive check out [this](https://cloud.google.com/docs/authentication/external/set-up-adc).

A simple approach would be to setup a service account and generate a service account key to use to authenticate. That can be seen here.

If the project drive API hasn't been used before it must be enabled, to do so you can go to

```
https://console.developers.google.com/apis/api/drive.googleapis.com/overview?project={project_code}
```