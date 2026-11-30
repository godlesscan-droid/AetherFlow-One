#!/bin/bash
FREE=$(df -k --output=avail /opt | tail -1)
test "$FREE" -ge 10485760
