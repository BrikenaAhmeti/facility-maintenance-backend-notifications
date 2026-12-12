#!/bin/sh
set -eu

su-exec rabbitmq rabbitmq-diagnostics -q check_running
stamp=/tmp/facility-rabbitmq-users
if [ ! -f "$stamp" ]; then
  su-exec rabbitmq rabbitmqctl -q import_definitions /etc/rabbitmq/service-users/service-users.json
  touch "$stamp"
fi
