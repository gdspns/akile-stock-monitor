runuser -u www -- git -C /www/wwwroot/akjk.ip520.top pull --ff-only

/www/server/panel/pyenv/bin/supervisorctl -c /etc/supervisor/supervisord.conf restart 'akile:*'

每次更新仓库需要运行
