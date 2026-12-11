
#!/usr/bin/env python3
# Interpretador de mensagens TP2 - Python 3.8+
# Protocolos:
#   1 - EVENTCAST (UDP)
#   2 - SUBCONTROL (TCP)

import re
import zlib


# ============================================================
# CONFIGURAÇÃO DO CHECKSUM
# ============================================================

MASCARA_CHECKSUM = 0x3F


def calculaChecksum(dados: bytes) -> int:
    return zlib.crc32(dados) & MASCARA_CHECKSUM


# ============================================================
# CONVERSÃO DE HEXADECIMAL
# ============================================================

def hex_to_bytes(value):
    """Converte hexadecimal com espaços, ':' ou '-' opcionais."""

    value = value.strip()
    value = re.sub(r"0x", "", value, flags=re.IGNORECASE)
    value = re.sub(r"[\s:\-]", "", value)

    if not value:
        raise ValueError("Não foi introduzido nenhum payload.")

    if len(value) % 2:
        raise ValueError(
            "Hexadecimal inválido: número ímpar de dígitos."
        )

    try:
        return bytes.fromhex(value)
    except ValueError:
        raise ValueError(
            "Payload inválido. Introduz apenas bytes em hexadecimal."
        )


# ============================================================
# CONVERSÃO DE TEXTO
# ============================================================

def decode_text(raw):
    """Converte bytes para UTF-8."""

    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return repr(raw)


# ============================================================
# FUNÇÕES AUXILIARES SUBCONTROL
# ============================================================

def tem_porta(udp: bool, ps: bool, rs: bool) -> bool:
    return (udp or rs) and not ps


def tem_topico(rs: bool, cs: bool) -> bool:
    return rs or cs


# ============================================================
# EVENTCAST - UDP
# ============================================================

def parse_eventcast(data):

    print("\n========== EVENTCAST / UDP ==========")

    if len(data) < 4:
        raise ValueError(
            "Mensagem demasiado curta: são necessários pelo menos 4 bytes."
        )

    # --------------------------------------------------------
    # CABEÇALHO
    # --------------------------------------------------------

    flags = data[0]

    ack = (flags >> 7) & 1
    qos_bit = (flags >> 6) & 1
    qos = qos_bit + 1
    checksum_recebido = flags & MASCARA_CHECKSUM

    message_id = int.from_bytes(data[1:3], byteorder="big")
    identificador = data[3]

    print("\n--- CABEÇALHO ---")

    print("Flags (hex):       0x{:02X}".format(flags))
    print("ACK:               {}".format(ack))
    print("QoS bit:           {}".format(qos_bit))
    print("QoS interpretado:  {}".format(qos))
    print("Message ID:        {}".format(message_id))
    print("Identificador:     {}".format(identificador))

    # --------------------------------------------------------
    # TÓPICO
    # --------------------------------------------------------

    offset = 4

    if offset >= len(data):
        print("\nTópico:            (ausente)")
        print("Métrica:           (ausente)")

    else:

        topic_length = data[offset]
        offset += 1

        if offset + topic_length > len(data):
            raise ValueError(
                "Comprimento do tópico excede os bytes disponíveis."
            )

        topic_raw = data[offset:offset + topic_length]
        offset += topic_length

        print("\n--- TÓPICO ---")

        print("Tamanho tópico:    {}".format(topic_length))
        print("Tópico:            {}".format(decode_text(topic_raw)))
        print("Tópico (hex):      {}".format(topic_raw.hex(" ")))

        # ----------------------------------------------------
        # MÉTRICA
        # ----------------------------------------------------

        if offset >= len(data):

            print("\nMétrica:           (ausente)")

        else:

            metric_length = data[offset]
            offset += 1

            if offset + metric_length > len(data):
                raise ValueError(
                    "Comprimento da métrica excede os bytes disponíveis."
                )

            metric_raw = data[offset:offset + metric_length]
            offset += metric_length

            print("\n--- MÉTRICA ---")

            print("Tamanho métrica:   {}".format(metric_length))
            print("Métrica:           {}".format(decode_text(metric_raw)))
            print("Métrica (hex):     {}".format(metric_raw.hex(" ")))

    # --------------------------------------------------------
    # VALIDAÇÃO DO CHECKSUM
    # --------------------------------------------------------

    print("\n--- CHECKSUM ---")

    if checksum_recebido == 0:

        print("Checksum recebido: 0x00")
        print("Estado:             NÃO INDICADO")
        print(
            "Nota: checksum zero pode significar ausência "
            "de checksum ou resultado CRC igual a zero."
        )

    else:

        # Limpar os bits 5-0 antes de recalcular.
        # O construtor calcula o CRC com estes bits a zero.

        dados_sem_checksum = bytearray(data)
        dados_sem_checksum[0] &= 0xC0

        checksum_calculado = calculaChecksum(
            bytes(dados_sem_checksum)
        )

        print(
            "Checksum recebido: 0x{:02X}".format(
                checksum_recebido
            )
        )

        print(
            "Checksum calculado: 0x{:02X}".format(
                checksum_calculado
            )
        )

        if checksum_recebido == checksum_calculado:

            print("Estado:             CORRETO")

        else:

            print("Estado:             INCORRETO")

    # --------------------------------------------------------
    # BYTES EXTRA
    # --------------------------------------------------------

    if offset < len(data):
        print("\nBytes extra:       {}".format(data[offset:].hex(" ")))


# ============================================================
# SUBCONTROL - TCP
# ============================================================

def parse_subcontrol(data):

    print("\n========== SUBCONTROL / TCP ==========")

    if len(data) < 2:
        raise ValueError(
            "Mensagem demasiado curta: são necessários pelo menos 2 bytes."
        )

    # --------------------------------------------------------
    # CABEÇALHO
    # --------------------------------------------------------

    flags = data[0]
    identificador = data[1]

    udp = (flags >> 7) & 1
    ps = (flags >> 6) & 1
    rs = (flags >> 5) & 1
    cs = (flags >> 4) & 1
    to = (flags >> 3) & 1
    qos_bit = (flags >> 2) & 1
    qos = qos_bit + 1

    print("\n--- CABEÇALHO ---")

    print("Flags (hex):       0x{:02X}".format(flags))
    print("UDP:               {}".format(udp))
    print("PS:                {}".format(ps))
    print("RS:                {}".format(rs))
    print("CS:                {}".format(cs))
    print("TO:                {}".format(to))
    print("QoS bit:           {}".format(qos_bit))
    print("QoS interpretado:  {}".format(qos))
    print("Reservado:         {}".format(flags & 0x03))
    print("Identificador:     {}".format(identificador))

    offset = 2

    # --------------------------------------------------------
    # PORTA
    # --------------------------------------------------------

    if tem_porta(udp, ps, rs):

        if offset + 2 > len(data):
            raise ValueError(
                "Falta a porta: são necessários 2 bytes."
            )

        porta = int.from_bytes(
            data[offset:offset + 2],
            byteorder="big"
        )

        offset += 2

        print("\n--- PORTA ---")
        print("Porta UDP:         {}".format(porta))
        print("Porta (hex):       0x{:04X}".format(porta))

    else:

        print("\nPorta UDP:         (ausente)")

    # --------------------------------------------------------
    # TÓPICO
    # --------------------------------------------------------

    if tem_topico(rs, cs):

        if offset >= len(data):
            raise ValueError(
                "Falta o tamanho do tópico."
            )

        # Ler o tamanho do tópico (1 byte).
        topic_length = data[offset]
        offset += 1

        # Verificar se existem bytes suficientes.
        if offset + topic_length > len(data):
            raise ValueError(
                "Comprimento do tópico excede os bytes disponíveis."
            )

        # Ler exatamente o número de bytes indicado.
        topic_raw = data[offset:offset + topic_length]
        offset += topic_length

        print("\n--- TÓPICO ---")

        print("Tamanho tópico:    {}".format(topic_length))
        print("Tópico:            {}".format(decode_text(topic_raw)))
        print("Tópico (hex):      {}".format(topic_raw.hex(" ")))

    else:

        print("\nTópico:            (ausente)")

    # --------------------------------------------------------
    # BYTES EXTRA
    # --------------------------------------------------------

    if offset < len(data):
        print("\nBytes extra:       {}".format(data[offset:].hex(" ")))


# ============================================================
# PROGRAMA PRINCIPAL
# ============================================================

def main():

    print("\n====================================")
    print("          INTERPRETADOR TP2")
    print("====================================")

    print("\n1 - EVENTCAST (UDP)")
    print("2 - SUBCONTROL (TCP)")
    print("0 - Sair")

    try:

        escolha = input("\nEscolhe o protocolo: ").strip()

        if escolha == "0":
            print("\nPrograma terminado.")
            return

        if escolha not in ("1", "2"):
            print("\nOpção inválida.")
            return

        while True:

            try:

                payload = input(
                    "\nInsere o payload: "
                )

                dados = hex_to_bytes(payload)

                if escolha == "1":
                    parse_eventcast(dados)

                elif escolha == "2":
                    parse_subcontrol(dados)

            except ValueError as erro:

                print("\nErro:", erro)

            except EOFError:

                print("\nA terminar...")
                break

            except KeyboardInterrupt:

                print("\n\nInterrompido pelo utilizador.")
                break

    except EOFError:

        print("\nA terminar...")

    print("\nPrograma terminado.")


if __name__ == "__main__":
    main()
