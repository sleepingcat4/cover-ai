#!/usr/bin/env python3
"""Maintain the loopback SSH bridge while the browser runs; prevent idle sleep."""
import signal
import subprocess
import time
import os

host=os.environ.get('AICOVER_SSH_HOST')
if not host:
    raise SystemExit('Set AICOVER_SSH_HOST to your existing SSH destination.')

running=True
child=None
def stop(*unused):
    global running
    running=False
    if child:child.terminate()
signal.signal(signal.SIGTERM,stop)
signal.signal(signal.SIGINT,stop)
awake=subprocess.Popen(['/usr/bin/caffeinate','-i','-w',str(__import__('os').getpid())])
try:
    while running:
        child=subprocess.Popen(['/usr/bin/ssh','-NT','-i',__import__('os').path.expanduser('~/.ssh/infra'),
            '-o','BatchMode=yes','-o','ExitOnForwardFailure=yes',
            '-o','ServerAliveInterval=20','-o','ServerAliveCountMax=3',
            '-L','127.0.0.1:19451:127.0.0.1:19451',host],
            stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        child.wait()
        if running:time.sleep(10)
finally:
    awake.terminate()
