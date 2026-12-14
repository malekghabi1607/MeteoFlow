"""Relais TCP de la démonstration hors ligne : seul point d'accès local au tableau de bord.

Docker Desktop ne publie pas de port pour un conteneur relié uniquement à un réseau interne. Le relais
rejoint le réseau interne et un réseau d'accès, et transmet chaque connexion à dashboard:8501, sans autre
destination possible. Au démarrage, il supprime sa route par défaut puis abandonne ses privilèges :
il reste joignable en local mais n'atteint pas Internet, comme le tableau de bord et tout le pipeline.
"""
import asyncio
import logging
import os
import pwd
import socket
import struct

TARGET_HOST = os.environ.get("RELAY_TARGET_HOST", "dashboard")
TARGET_PORT = int(os.environ.get("RELAY_TARGET_PORT", "8501"))
LISTEN_PORT = int(os.environ.get("RELAY_LISTEN_PORT", "8501"))
log = logging.getLogger("relay")


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()


async def handle(client_reader, client_writer) -> None:
    try:
        target_reader, target_writer = await asyncio.wait_for(
            asyncio.open_connection(TARGET_HOST, TARGET_PORT), timeout=5)
    except (OSError, asyncio.TimeoutError) as error:
        log.warning("tableau de bord injoignable (%s)", type(error).__name__)
        client_writer.close()
        return
    await asyncio.gather(pipe(client_reader, target_writer), pipe(target_reader, client_writer))


RTM_DELROUTE, NLM_F_REQUEST, NLM_F_ACK, RT_TABLE_MAIN, RT_SCOPE_NOWHERE, ESRCH = 25, 1, 4, 254, 255, 3


def delete_default_route() -> bool:
    """Supprime une route IPv4 par défaut (équivalent de « ip route del default ») ; False s'il n'y en a plus."""
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, 0) as sock:
        rtmsg = struct.pack("BBBBBBBBI", socket.AF_INET, 0, 0, 0, RT_TABLE_MAIN, 0, RT_SCOPE_NOWHERE, 0, 0)
        header = struct.pack("IHHII", 16 + len(rtmsg), RTM_DELROUTE, NLM_F_REQUEST | NLM_F_ACK, 1, 0)
        sock.sendto(header + rtmsg, (0, 0))
        error = struct.unpack("i", sock.recv(4096)[16:20])[0]
    if error == -ESRCH:
        return False
    if error:
        raise OSError(-error, os.strerror(-error))
    return True


RTF_REJECT = 0x0200


def has_default_route(ipv4_table: str = "/proc/net/route", ipv6_table: str = "/proc/net/ipv6_route") -> bool:
    """Vrai s'il reste une route par défaut IPv4, ou IPv6 hors boucle locale et hors route de rejet."""
    with open(ipv4_table, encoding="ascii") as routes:
        if any(line.split()[1] == "00000000" for line in list(routes)[1:]):
            return True
    try:
        with open(ipv6_table, encoding="ascii") as routes:
            entries = [line.split() for line in routes if line.strip()]
    except FileNotFoundError:  # IPv6 absent du noyau : aucune route possible
        return False
    return any(fields[0] == "0" * 32 and fields[1] == "00" and fields[-1] != "lo"
               and not int(fields[8], 16) & RTF_REJECT for fields in entries)


def isolate() -> None:
    """Retire toute route vers l'extérieur, puis abandonne les privilèges root.

    Les connexions du port publié arrivent par la passerelle du réseau d'accès, joignable sans route par
    défaut : le relais reste accessible en local mais ne peut plus atteindre Internet.
    """
    while delete_default_route():
        pass
    if has_default_route():
        raise SystemExit("route par défaut toujours présente : relais non démarré")
    user = pwd.getpwnam(os.environ.get("RELAY_USER", "meteoflow"))
    os.setgroups([])
    os.setgid(user.pw_gid)
    os.setuid(user.pw_uid)
    log.info("route par défaut supprimée, privilèges abandonnés (%s)", user.pw_name)


async def main() -> None:
    server = await asyncio.start_server(handle, "0.0.0.0", LISTEN_PORT)
    log.info("relais actif : port %s -> %s:%s", LISTEN_PORT, TARGET_HOST, TARGET_PORT)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if os.environ.get("RELAY_ISOLATE") == "1":
        isolate()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
