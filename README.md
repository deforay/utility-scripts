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
sudo switch-php 8.4 --fpm
sudo switch-php 8.4 --mod-php
```

`--fpm` makes Apache run PHP through PHP-FPM with `mpm_event`. `--mod-php` makes Apache run PHP as mod_php with `mpm_prefork`. Without either flag, the server keeps how Apache runs PHP now. A server with no PHP in Apache yet gets mod_php.

`--fpm` tests every site Apache serves, before and after the switch. Each site that ran the test page before must run it through PHP-FPM after. Then the `libapache2-mod-php` packages are removed. If any of those sites fails, Apache goes back to mod_php. A site that already failed before the switch is reported but not counted.

Under PHP-FPM, switch-php also sizes the pool from RAM in `/etc/php/<version>/fpm/pool.d/zz-switch-php.conf`. The pool gets 40% of RAM at about 64 MB a request, from 10 to 100 requests at once. It also gives PHP-FPM requests an hour to answer in the Apache config `switch-php-fpm`. Apache's default is 300 seconds, and mod_php has no such limit. Both files are rewritten on each run.

`lamp-setup.sh` accepts the same `--fpm` and `--mod-php` flags and passes them to switch-php.
