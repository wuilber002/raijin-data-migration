# Experimentos de capacidade por arquivos/minuto

Na transferência contínua o controlador testa uma vaga adicional para uma
coorte local de cópias diretas de até 1 MiB, incluindo arquivos vazios.
Conta recibos após o commit da evidência OCI, não tentativas nem apenas
retornos sem exceção. É uma taxa operacional, não um relatório de objetos
distintos. Mantém o limite de banda e as medições em Mbps separados.

São três janelas independentes de pelo menos 20 s para a linha de base e
três para validação. Cada uma exige pelo menos duas entregas por vaga e
evidência de preenchimento do alvo. Uma mediana estável permite testar
uma vaga, sem ultrapassar a disponibilidade local ou os tetos do host,
banco e lane. Aprovação exige ganho acima de 5% e do dobro do maior desvio
absoluto mediano. Sem ganho, a vaga é retirada das próximas admissões;
não se interrompem cópias. Há 60 s de espera antes de reunir nova evidência.

Falhas, objetos grandes, outro despachante ativo, pressão de capacidade,
troca de coorte ou janelas sem evidência suficiente descartam o teste local.
O controlador normal continua responsável por Mbps. Nenhuma amostra de
arquivos/min é gravada como Mbps. Acompanhar target_workers, approved_workers,
decision_reason e eventos CONTINUOUS_TRANSFER_LANE_CONCURRENCY_CHANGED.
Comparar arquivos distintos confirmados por minuto, ocupação, erros, tempo
de claim e Mbps de multipart antes e depois. Não há parâmetro novo.
