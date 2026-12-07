import socket
from typing import Tuple

def interpretar_SubControl(dados: bytearray) -> Tuple[bool, bool, bool, bool, bool, int, int, int, str]:
    if len(dados) < 2:
        raise ValueError("Mensagem incompleta: faltam flags/identificador.")

    flags = dados[0]
    identificador = dados[1]

    udp = bool(flags & 0b10000000)
    ps  = bool(flags & 0b01000000)
    rs  = bool(flags & 0b00100000)
    cs  = bool(flags & 0b00010000)
    to  = bool(flags & 0b00001000)
    qos = ((flags >> 2) & 0b1) + 1

    posicao = 2
    porta = 0
    topico = ""

    if tem_porta(udp, ps, rs):
        if posicao + 2 > len(dados):
            raise ValueError("Mensagem incompleta: falta a porta UDP.")
        porta = int.from_bytes(dados[posicao:posicao + 2], byteorder="big")
        posicao += 2

    if tem_topico(rs, cs):
        if posicao + 1 > len(dados):
            raise ValueError("Mensagem incompleta: falta o tamanho do tópico.")
        tamanhoTopico = dados[posicao]
        posicao += 1
        if posicao + tamanhoTopico > len(dados):
            raise ValueError("Mensagem incompleta: tópico truncado.")
        topico = dados[posicao:posicao + tamanhoTopico].decode("utf-8")

    return (udp, ps, rs, cs, to, qos, identificador, porta, topico)

def constroiUDPMessage(identificador: int, portaUDP: int) -> bytes:
    return constroiMessage(
        udp=True,
        ps=False,
        rs=False,
        cs=False,
        to=False,
        qos=1,
        id=identificador,
        topico="",
        porta=portaUDP
    )

def constroiTOMessage(ps: bool, identificador: int) -> bytes:
    return constroiMessage(
            udp=False,
            ps=ps,
            rs=False,
            cs=False,
            to=True,
            qos=1,
            id=identificador,
            topico="",
            porta=0
        )

def constroiMessageBA(udp: bool, ps: bool, rs: bool, cs: bool, to: bool, qos: int, id: int, topico: str, porta: int) -> bytearray:
    flags = (
        (int(udp) << 7) |
        (int(ps)  << 6) |
        (int(rs)  << 5) |
        (int(cs)  << 4) |
        (int(to)  << 3) |
        ((qos-1)  << 2)
    )

    mensagem = bytearray()
    mensagem.append(flags)
    mensagem.append(id)

    if tem_porta(udp, ps, rs):
        mensagem.extend(porta.to_bytes(2, byteorder="big"))

    if tem_topico(rs, cs):
        topicoB = topico.encode("utf-8")
        if len(topicoB) > 255:
            raise ValueError("Tópico demasiado grande (máx. 255 bytes).")
        mensagem.append(len(topicoB))
        mensagem.extend(topicoB)

    return mensagem

def constroiMessage(udp: bool,ps: bool,rs: bool,cs: bool,to: bool,qos: int,id: int,topico: str,porta: int) -> bytes:  
    return bytes(constroiMessageBA(
                udp=udp,
                ps=ps,
                rs=rs,
                cs=cs,
                to=to,
                qos=qos,
                id=id,
                topico=topico,
                porta=porta
            ))

def _recv_exato(sock: socket.socket, n: int, inicio: bool = False) -> bytes:
    dados = bytearray()
    while len(dados) < n:
        parte = sock.recv(n - len(dados))
        if not parte:
            if inicio and not dados:
                raise ConnectionError("Ligação TCP terminada")
            raise ConnectionError("Ligação terminada a meio de uma mensagem")
        dados.extend(parte)
    return bytes(dados)

def recebeMensagemSubControl(client_socket: socket.socket) -> bytearray:
    resultado = bytearray(_recv_exato(client_socket, 2, inicio=True))

    flags = resultado[0]
    udp = bool(flags & 0b10000000)
    ps  = bool(flags & 0b01000000)
    rs  = bool(flags & 0b00100000)
    cs  = bool(flags & 0b00010000)

    com_porta = tem_porta(udp, ps, rs)
    com_topico = tem_topico(rs, cs)

    # Porta (2Bytes) e tamanho do tópico (1Byte) são campos de tamanho fixos: lidos de uma vez
    fixos = (2 if com_porta else 0) + (1 if com_topico else 0)
    if fixos:
        resultado.extend(_recv_exato(client_socket, fixos))

    # O tamanho do tópico é o último byte lido
    if com_topico:
        resultado.extend(_recv_exato(client_socket, resultado[-1]))

    return resultado

def alteraPorta(mensagem: bytearray, porta: int) -> bytearray:
    novaMensagem = bytearray(mensagem)
    flags = novaMensagem[0]

    # QoS = 1 -> limpar apenas o bit 2
    novaMensagem[0] = flags & 0b11111011

    udp = bool(flags & (1 << 7))
    ps  = bool(flags & (1 << 6))
    rs  = bool(flags & (1 << 5))

    if tem_porta(udp, ps, rs):
        novaMensagem[2:4] = (porta & 0xFFFF).to_bytes(2, byteorder="big")

    return novaMensagem

def tem_porta(udp: bool, ps: bool, rs: bool) -> bool:
    # Subscrição (rs, não publisher) ou mensagem com a porta UDP de dados do broker
    return (udp or rs) and not ps

def tem_topico(rs: bool, cs: bool) -> bool:
    # Registo ou cancelamento
    return rs or cs