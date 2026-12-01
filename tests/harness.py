"""Test-harness helpers shared by the network tests.

Two platform/fixture problems have to be solved before these tests can talk to
a real broker:

* pytest-socket replaces `socket.socket` and `socket.create_connection`
  with a guard that refuses hosts outside its allow list.  Home Assistant's own
  test setup calls `disable_socket`, which re-arms that guard for every test
  even with `--force-enable-socket` (see `pytest.ini`), so
  :func:'restore_real_sockets' undoes it again.  The genuine objects are
  remembered here, at import time, so nothing depends on a private name of
  either package.
* paho dials the (host, port) pair it was configured with and lets the
  operating system pick the address family.  On this machine a loopback name
  resolves to the v6 loopback first while the brokers of the suite listen on
  127.0.0.1 alone, so :func:'paho_getaddrinfo' narrows the answer of the real
  resolver down for a loopback name; it is installed as the resolver hook of
  the integration and reached through that module's own socket namespace.
* On Windows the default asyncio loop is the *proactor* loop, which hands
  socket data only to code awaiting inside the loop thread.  Home Assistant
  creates the writer of `asyncio.open_connection` (through
  `aiohappyeyeballs`) in an *executor* thread, where the proactor has no
  event to read, so the CONNECT packet never reaches the kernel and every
  connection to the broker times out.  Home Assistant itself therefore
  recommends the selector loop on Windows; :func:'patch_event_loop_policy'
  makes that loop the policy of the whole suite and pre-creates the test loop,
  because the loop of an already running test cannot be replaced any more.
  The wrapper of `asyncio.set_event_loop_policy` deliberately stays in place
  for the whole session: Home Assistant's fixtures request the platform default
  policy again during setup, which without the wrapper would mean the proactor.

On top of that Windows lacks `os.fchmod`, which Home Assistant's storage
helper nevertheless calls for every non-private write (the name stays hidden
behind a `sys.platform != "win32"` constant).  Without it the `http`
component and therefore `camera`/`image`/`notify` fail to set up, so the
shim below replaces the call with the no-op the platform performs anyway.
"""

from __future__ import annotations

import asyncio
import os
import socket
import sys
from typing import Any

#: Host names that stand for the loopback interface.
_LOOPBACK_NAMES = frozenset(("localhost", "ip6-loopback", "ip6-localhost"))
#: The literal address of the v4 loopback, which the resolver answers with the
#: v6 loopback as well when the host is spelled as a name somewhere else.
_LOOPBACK_V4_ADDRESSES = frozenset(("127.0.0.1",))

#: The genuine socket class, factories and resolver, captured before
#: pytest-socket replaces them (pytest-socket keeps a reference to whatever the
#: module attribute held when it was imported, so restoring these values also
#: stops a later ``disable_socket()`` from re-arming its guard).
REAL_SOCKET = socket.socket
REAL_GETADDRINFO = socket.getaddrinfo
REAL_CREATE_CONNECTION = socket.create_connection
#: The unguarded ``connect`` method of the real socket class: the guard of
#: pytest-socket is installed on the class it replaces, so a socket created
#: through :data:`REAL_SOCKET` never reaches it and no allow list applies.
REAL_SOCKET_CONNECT = REAL_SOCKET.connect


def paho_getaddrinfo(host: Any, port: Any, *args: Any, **kw: Any) -> Any:
    """Resolve *host* as paho would, but never through the v6 loopback.

    paho dials the (host, port) pair it was configured with and lets the
    operating system pick the address family.  On a machine where a loopback
    name resolves to the v6 loopback first, the attempt is refused before the
    CONNECT is written - the broker of this suite listens on 127.0.0.1 alone -
    and the refusal surfaces only as a later read error that the suite would
    blame as a timeout.  So the answer of the real resolver is narrowed down,
    for a loopback name or a v4 loopback literal, to the families a broker on
    the v4 loopback can actually be reached with; the literal goes through the
    real resolver as well, so only the family of the reply is decided here.
    Every other host is passed through untouched.

    This is the hook of :data:`client.GETADDRINFO_OVERRIDE`, and it is reached
    through the resolver proxy of ``client.PAHO_SOCKET_NAMESPACE``, which keeps
    paho's own ``create_connection``: the ordering of the answers, the timeout
    and the error of a refused connection stay exactly the production ones.
    """
    infos = REAL_GETADDRINFO(host, port, *args, **kw)
    loopback = isinstance(host, str) and (
        host.lower() in _LOOPBACK_NAMES or host in _LOOPBACK_V4_ADDRESSES
    )
    if loopback:
        v4 = [info for info in infos if info[0] == socket.AF_INET]
        if not v4:
            raise OSError(97, "no IPv4 loopback address")
        infos = v4
    return infos


def _install_fchmod_shim() -> None:
    """Give Home Assistant's storage helper the ``os.fchmod`` of a POSIX platform.

    Windows lacks the call but the helper guards it behind a ``sys.platform !=
    "win32"`` constant, so on this platform the guard is wrong and every
    non-private write raises.  The no-op below is what the platform performs
    anyway; without it the ``http`` component, and with it ``camera``, ``image``
    and ``notify``, fails to set up.
    """
    if sys.platform == "win32" and not hasattr(os, "fchmod"):

        def fchmod(_fd: int, _mode: int) -> None:
            """Pretend the mode of an open file changed."""

        os.fchmod = fchmod  # type: ignore[attr-defined]


_install_fchmod_shim()


_SELECTOR_FLAG = "_mm_selector_policy"
_ORIG_SET_POLICY = "_mm_orig_set_event_loop_policy"


#: set once :func:`restore_real_sockets` has seen the guard of pytest-socket, and
#: the resolver installed by it.  A mutable container keeps the helpers below free
#: of a ``global`` statement.
#: the default of the standard factory for "no timeout given".
_UNSET = object()
_STATE: dict[str, Any] = {"guard_armed": False}


def _guarded() -> bool:
    """Return True while a guard of pytest-socket is in place."""
    return socket.socket is not REAL_SOCKET or socket.create_connection is not (
        REAL_CREATE_CONNECTION
    )


def _unguarded_create_connection(
    address: Any,
    timeout: Any = None,
    source_address: Any = None,
    *,
    all_errors: bool = False,
) -> Any:
    """Connect to *address* without ever asking a guarded socket class.

    A copy of the factory of the standard library that differs in one place only:
    the socket is built through :data:`REAL_SOCKET` and the resolver through
    :data:`REAL_GETADDRINFO`, so a guard that is (or gets) installed on the module
    attribute ``socket.socket`` cannot refuse the connection - which matters
    because Home Assistant re-arms that guard during the setup of every test, and
    because the loopback name of a broker resolves to ``::1`` as well while the
    brokers of this suite listen on 127.0.0.1 alone.  The answers of the resolver
    are ordered by the operating system and tried in turn, exactly as the standard
    factory does it.
    """
    host, port = address
    exceptions: list[Exception] = []
    err: Exception | None = None
    for res in REAL_GETADDRINFO(host, port, 0, socket.SOCK_STREAM):
        af, socktype, proto, _canonname, sa = res
        sock = None
        try:
            sock = REAL_SOCKET(af, socktype, proto)
            if timeout is not _UNSET:
                sock.settimeout(timeout)
            if source_address:
                sock.bind(source_address)
            sock.connect(sa)
            _STATE["socket"] = sock
            return _STATE.pop("socket")
        except OSError as error:
            err = error
            exceptions.append(error)
            if sock is not None:
                sock.close()

    if err is not None:
        if all_errors:
            raise ExceptionGroup("create_connection failed", exceptions)
        raise err
    raise OSError("getaddrinfo failed")


def restore_real_sockets() -> None:
    """Replace a guarded ``socket.socket`` with the real class.

    A guard that is armed at this point is remembered, because the resolver of
    the standard library would otherwise keep handing out sockets whose
    ``connect`` the guard refuses: under the hook of the integration those
    sockets are created by :func:`_unguarded_getaddrinfo` instead.
    """
    if socket.socket is not REAL_SOCKET:
        _STATE["guard_armed"] = True
        socket.socket = REAL_SOCKET  # type: ignore[misc]
    # The factory of the standard library builds its socket through the module
    # global ``socket.socket``, so a guard that Home Assistant arms again later
    # would still refuse the connection.  The unguarded factory keeps working
    # under such a guard, which is why it stays installed for the session.
    if socket.create_connection is not _unguarded_create_connection:
        socket.create_connection = _unguarded_create_connection  # type: ignore[misc]
    if REAL_SOCKET.connect is not REAL_SOCKET_CONNECT:
        REAL_SOCKET.connect = REAL_SOCKET_CONNECT  # type: ignore[method-assign]


def _unguard_new_event_loop() -> None:
    """Wrap every policy's ``new_event_loop`` so sockets stay un-guarded."""
    policies = [getattr(asyncio, "DefaultEventLoopPolicy")]  # noqa: B009
    # The three spellings above use :func:`getattr` on purpose: the names only
    # exist on the Windows flavour of the type stubs, and a direct attribute
    # access would be an unresolved symbol for a type checker on Linux.
    for name in ("WindowsSelectorEventLoopPolicy", "WindowsProactorEventLoopPolicy"):
        policy_cls = getattr(asyncio, name, None)
        if policy_cls is not None:
            policies.append(policy_cls)
    for policy_cls in policies:
        original = policy_cls.__dict__.get("new_event_loop")
        if original is None or getattr(original, "_mm_unguarded", False):
            continue

        def _make(orig: Any) -> Any:
            def new_event_loop(self: Any) -> asyncio.AbstractEventLoop:
                """Create the next loop with the real socket class restored."""
                restore_real_sockets()
                return orig(self)

            new_event_loop._mm_unguarded = True  # type: ignore[attr-defined]
            return new_event_loop

        policy_cls.new_event_loop = _make(original)  # type: ignore[method-assign]


def selector_policy() -> Any:
    """Return a selector policy that reports itself as the Windows default.

    pytest-asyncio only installs a loop when the policy it is handed is (or
    claims to be) the platform default; keeping ``__class__`` in the instance
    ``__dict__`` makes ``isinstance`` checks see the proactor policy while loop
    creation stays selector based.
    """
    if not hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
        return getattr(asyncio, "DefaultEventLoopPolicy")()  # noqa: B009

    # the Windows-only spelling of the stubs is read through ``getattr`` for
    # the same reason the two other Windows names in this module are.  Local
    # classes cannot be typed through such a dynamic base, so both type
    # checkers are told to look past the subclass statement itself.
    selector_policy = getattr(asyncio, "WindowsSelectorEventLoopPolicy")  # noqa: B009

    class SelectorAsDefault(selector_policy):  # type: ignore[valid-type]
        """Selector loop policy masquerading as the proactor default."""

    policy = SelectorAsDefault()
    # ``getattr`` for the proactor name: see :func:`_unguard_new_event_loop`
    # for why the Windows-only spellings of the asyncio stubs are read that way.
    policy.__dict__["__class__"] = getattr(asyncio, "WindowsProactorEventLoopPolicy")  # noqa: B009
    policy.__dict__[_SELECTOR_FLAG] = True
    return policy


def _is_selector_policy(policy: Any) -> bool:
    """Return True for the masquerading policy above (or a plain selector)."""
    return bool(getattr(policy, _SELECTOR_FLAG, False)) or isinstance(
        policy,
        getattr(asyncio, "WindowsSelectorEventLoopPolicy"),  # noqa: B009
    )


def _patch_set_policy() -> None:
    """Make ``asyncio.set_event_loop_policy`` install *selector* loops.

    Home Assistant's harness sets the platform default policy, which on Windows
    is the proactor variant; the swap keeps that call working and only replaces
    the policy object.  The selector policy reports itself as a proactor policy
    instance because pytest-asyncio otherwise keeps its own loop.
    """
    original = asyncio.set_event_loop_policy

    def set_event_loop_policy(policy: Any) -> None:
        """Swap default/proactor requests for the selector policy."""
        if (
            policy is None
            or isinstance(
                policy,
                getattr(asyncio, "WindowsProactorEventLoopPolicy"),  # noqa: B009
            )
            or _is_selector_policy(policy)
        ):
            original(selector_policy())
        else:
            original(policy)

    set_event_loop_policy._mm_selector = True  # type: ignore[attr-defined]
    setattr(set_event_loop_policy, _ORIG_SET_POLICY, original)
    asyncio.set_event_loop_policy = set_event_loop_policy  # type: ignore[attr-defined]


def unpatch_set_event_loop_policy() -> None:
    """Restore the original ``asyncio.set_event_loop_policy``.

    Only needed to hand the suite back to the caller; see
    :func:`patch_event_loop_policy` for why the wrapper normally stays.
    """
    original = getattr(asyncio.set_event_loop_policy, _ORIG_SET_POLICY, None)
    if original is not None:
        asyncio.set_event_loop_policy = original  # type: ignore[attr-defined]


def patch_event_loop_policy() -> None:
    """Install the selector loop policy and pre-create the test loop."""
    restore_real_sockets()
    _unguard_new_event_loop()
    if not getattr(asyncio.set_event_loop_policy, "_mm_selector", False):
        _patch_set_policy()
    policy = selector_policy()
    asyncio.set_event_loop_policy(policy)
    policy.set_event_loop(policy.new_event_loop())
