"""Ciclo de vida de aplicaciones Bubblewrap con un espacio de PID por aplicación."""

import json
import os
import select
import signal
import subprocess
import time
from contextlib import contextmanager, suppress
from pathlib import Path

SIGNALS = (signal.SIGTERM, signal.SIGHUP, signal.SIGINT)


def identity(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return fields[19] if fields[0] not in ("Z", "X") else None
    except (FileNotFoundError, ProcessLookupError):
        return None


@contextmanager
def defer_signals():
    pending = []
    previous = {sig: signal.signal(sig, lambda num, frame: pending.append(num)) for sig in SIGNALS}
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        if pending:
            signal.raise_signal(pending[0])


def read_info(fd):
    data = bytearray()
    end = time.monotonic() + 15
    while len(data) < 8192:
        remaining = end - time.monotonic()
        if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
            raise TimeoutError("Bubblewrap sin respuesta")
        chunk = os.read(fd, 8192 - len(data))
        if not chunk:
            return json.loads(data)
        data.extend(chunk)
    raise ValueError("Identidad de Bubblewrap demasiado grande")


def spawn(args, env, log):
    read, write = os.pipe()
    try:
        try:
            proc = subprocess.Popen(
                [*args[:1], "--info-fd", str(write), *args[1:]],
                env=env,
                pass_fds=(write,),
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            os.close(write)
        try:
            info = read_info(read)
            init = info["child-pid"]
            namespace = info["pid-namespace"]
            if namespace == os.stat("/proc/self/ns/pid").st_ino:
                raise RuntimeError("Se requiere un espacio de PID privado")
            proc.init_fd = os.pidfd_open(init)
            try:
                for _ in range(150):
                    children = Path(f"/proc/{init}/task/{init}/children").read_text().split()
                    if children:
                        app = int(children[0])
                        fd = os.pidfd_open(app)
                        if os.stat(f"/proc/{app}/ns/pid").st_ino != namespace:
                            os.close(fd)
                            raise RuntimeError("PID fuera del espacio de la aplicación")
                        proc.app_fd = fd
                        return proc
                    time.sleep(0.02)
                raise TimeoutError("No se encontró la aplicación")
            except BaseException:
                os.close(proc.init_fd)
                raise
        except BaseException:
            proc.kill()
            proc.wait(timeout=10)
            raise
    finally:
        os.close(read)


def shutdown(children, grace=60):
    for sig, key, timeout in [(signal.SIGTERM, "app_fd", grace), (signal.SIGKILL, "init_fd", 10)]:
        for child in children:
            if child.poll() is None:
                with suppress(ProcessLookupError):
                    signal.pidfd_send_signal(getattr(child, key), sig)
        deadline = time.monotonic() + timeout
        while any(c.poll() is None for c in children) and time.monotonic() < deadline:
            time.sleep(0.1)
    pending = {child.init_fd for child in children}
    end = time.monotonic() + 10
    while pending and time.monotonic() < end:
        pending.difference_update(
            select.select(list(pending), [], [], max(0, end - time.monotonic()))[0]
        )
    for child in children:
        os.close(child.app_fd)
        os.close(child.init_fd)
    if pending or any(c.poll() is None for c in children):
        raise RuntimeError("Persisten aplicaciones en sus espacios de PID")
