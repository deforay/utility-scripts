# Collection of Useful Scripts

Automate basic tasks with these scripts.

## Switch between PHP versions

#### Setup

```bash
sudo wget https://raw.githubusercontent.com/deforay/utility-scripts/master/php/switch-php -O /usr/local/bin/switch-php
sudo chmod +x /usr/local/bin/switch-php
```

#### Usage

```bash
sudo switch-php 7.4
sudo switch-php 8.2
sudo switch-php 8.5 --fpm
sudo switch-php 8.5 --mod-php
```

`--fpm` makes Apache run PHP through PHP-FPM with `mpm_event`. `--mod-php` makes Apache run PHP as mod_php with `mpm_prefork`. Without either flag, the server keeps how Apache runs PHP now. A server with no PHP in Apache yet gets mod_php.

`--fpm` tests every site Apache serves, before and after the switch. Each site that ran the test page before must run it through PHP-FPM after. Then the `libapache2-mod-php` packages are removed. If any of those sites fails, Apache goes back to mod_php. A site that already failed before the switch is reported but not counted.

Under PHP-FPM, switch-php also sizes the pool from RAM in `/etc/php/<version>/fpm/pool.d/zz-switch-php.conf`. The pool gets 40% of RAM at about 64 MB a request, from 10 to 100 requests at once. It also gives PHP-FPM requests an hour to answer in the Apache config `switch-php-fpm`. Apache's default is 300 seconds, and mod_php has no such limit. Both files are rewritten on each run.

When the server has app pools whose Apache conf is on, the budget is split evenly between them and the `www` pool. The `www` pool then gets one share and starts workers only on demand. Each app pool sets its own `pm.max_children`, and the second line of `zz-switch-php.conf` names the share.

#### App pools

An app on a shared server can run in its own PHP-FPM pool with its own limits. The app writes two files:

| File | Content |
|---|---|
| `/etc/php/<version>/fpm/pool.d/app-<name>.conf` | The pool, listening on `/run/php/app-<name>.sock` |
| `/etc/apache2/conf-available/fpm-pool-<name>.conf` | Sends the app's web root to that socket |

`<name>` is lower-case letters, digits and dashes. Both files must be regular files, not links, owned by root, that no other user can write. The pool must listen on `/run/php/app-<name>.sock`, and Apache's user must be able to connect to it. The Apache conf must send one folder's pages, inside a `<Directory>` for that folder, to its own proxy worker name, `fcgi://app-<name>/`:

```apache
<IfModule proxy_fcgi_module>
    <Proxy "fcgi://app-<name>/">
        ProxySet timeout=3600
    </Proxy>
    <Directory "/var/www/<app>/public">
        <FilesMatch ".+\.ph(ar|p|tml)$">
            SetHandler "proxy:unix:/run/php/app-<name>.sock|fcgi://app-<name>/"
        </FilesMatch>
    </Directory>
</IfModule>
```

Apache shares one connection pool for each worker name. A conf that reused `fcgi://localhost/` would send every site with that name to the same PHP-FPM pool.

Before PHP-FPM restarts, switch-php renames a pool file out of `*.conf`, so PHP-FPM no longer reads it, when:

- the file is a link, or another user than root can write it, or it has an `include=` line. It becomes `app-<name>.conf.unsafe.<time>`;
- PHP-FPM rejects it (`php-fpm<version> -t`). It becomes `app-<name>.conf.broken.<time>`. A pool that the run is moving to another version goes back to the version it came from instead.

If PHP-FPM rejects its config without any app pool file, it is not restarted or reloaded, and switch-php stops with an error. The tests run on a copy of the config, so no live file changes until the answer is known.

On each run under PHP-FPM, switch-php switches an app pool conf off, and that app uses the `www` pool, when:

- the conf or its pool file is a link, or another user than root can write it;
- the conf does not send one folder to its own worker name, names a `proxy:` handler or `unix:` socket in any other directive (such as `AddHandler` or `RewriteRule [H=...]`), names another `fcgi://` worker (such as `ProxySet fcgi://localhost/`), has a `SetHandler` or `ProxyPass` to any other URL, has a `<ProxyMatch>` section or a `${...}` variable, has an `Include`, `IncludeOptional` or `Use` line or a line continued with `\`, or its folder holds the `DocumentRoot` of more than one enabled site;
- the pool does not listen on its socket, or does not answer there for Apache's user;
- the conf fails Apache's config test. When Apache's config test already fails without it, a conf that was off stays off;
- the conf's name has characters other than lower-case letters, digits and dashes;
- the conf or the pool file is gone. Until that run, the app's pages get HTTP 503.

Apache reads `/etc/apache2/conf-enabled`. An `fpm-pool-<name>.conf` there that is not a link to the same file in `conf-available` is renamed to `.off.<time>`, so Apache no longer reads it.

If the sites fail the test page after a run switched an app pool conf on, switch-php switches those confs off and tests again before it goes back to another PHP or to mod_php. If the sites then pass, each such conf is renamed to `fpm-pool-<name>.conf.failed.<time>`, so the next run does not switch it on again. Otherwise they were not shown to be the cause: they stay off under their own names for the rest of the run, a rollback included, and the next run tries them again.

switch-php keeps app pools working:

- Every run under PHP-FPM moves the app pools of other PHP versions to the version Apache uses. A pool that the target PHP-FPM rejects stays on the version it came from, and its conf is off. A run under mod_php does not move them.
- When two versions have a pool of the same name, the copy of the version Apache used is kept. The other copy is renamed `app-<name>.conf.off.<time>`.
- A move waits for the old PHP-FPM to finish its running requests and let go of the pool sockets, for up to 330 seconds. A socket the running target PHP-FPM holds itself is not waited for. If that takes longer, the pools and the renamed copies go back, the old PHP-FPM reads them again, and switch-php stops with an error.
- If the new PHP-FPM does not start, the pools and the renamed copies go back, and the old PHP-FPM reloads. A reload lets running requests finish. When the run moved app pools and the PHP-FPM that Apache's `php<version>-fpm` conf names is not running, switch-php starts it.
- A move to mod_php switches off every app pool conf. A move back to PHP-FPM switches them on again, except a conf renamed to `.failed.<time>`.

`lamp-setup.sh` accepts the same `--fpm` and `--mod-php` flags and passes them to switch-php.
