#!/bin/sh
set -e

# IPv4
ip addr add 192.168.10.2/24 dev eth1
# ip link set dev eth1 mtu 1500
ip link set eth1 up

apk add --no-cache iperf3

# Delete unwanted default route in management network (172.20.20.1 is docker host aka "router")
ip route del default via 172.20.20.1

# Set actual default route
ip route add default via 192.168.10.1 dev eth1

# Have to set MTU to 1500 because the containerlab/Docker network does not reliably handle larger packets (drops packets)
ip link set eth1 mtu 1500

iperf3 -s -D

# TODO: Add IPv6, delete existing IPv6 default route and add new one (TBD)