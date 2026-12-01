#!/usr/bin/env bash
# ============================================================
# Keepalived 健康检查脚本 - HAProxy
# 部署位置: /etc/keepalived/check_haproxy.sh (chmod 755)
# 返回码: 0=健康, 1=不健康(Keepalived 据此触发 VIP 漂移)
# ============================================================
set -u

# 进程存活即视为健康
if pgrep -x haproxy >/dev/null 2>&1; then
    exit 0
fi

# 进程不存在时尝试拉起一次
systemctl restart haproxy >/dev/null 2>&1
sleep 2

if pgrep -x haproxy >/dev/null 2>&1; then
    exit 0
fi

exit 1
