#!/usr/bin/env bash
# ============================================================
# Keepalived VIP 切换通知脚本
# 部署位置: /etc/keepalived/notify.sh (chmod 755)
# 用法: notify.sh master|backup|fault
#
# 告警接入: 取消下方 webhook / 邮件注释并填入实际地址
# ============================================================
set -u

STATE="${1:-unknown}"
HOSTNAME="$(hostname)"
VIP="10.0.1.100"
DATE="$(date '+%Y-%m-%d %H:%M:%S')"

MESSAGE="[${DATE}] ${HOSTNAME} VRRP state changed to ${STATE} (VIP=${VIP})"

# 本地留痕
echo "${MESSAGE}" >> /var/log/keepalived-notify.log

# 企业微信 / 钉钉 webhook 示例
# WEBHOOK_URL="https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=xxx"
# curl -sS -m 3 -X POST "${WEBHOOK_URL}" \
#     -H "Content-Type: application/json" \
#     -d "{\"msgtype\":\"text\",\"text\":{\"content\":\"${MESSAGE}\"}}"

# 邮件示例
# echo "${MESSAGE}" | mail -s "Keepalived VIP switch" ops@example.com

exit 0
