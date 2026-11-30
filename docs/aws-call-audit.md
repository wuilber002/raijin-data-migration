# Evidência das chamadas AWS

Clientes STS, S3 e S3 Control criados pela API e pelos workers passam pela
fábrica `app.aws_call_audit.audited_session`. O componente registra um evento
`AWS_API_CALL` por operação concluída ou erro de transporte no log da
aplicação, que é coletado pelo bundle de diagnóstico dentro do período escolhido.

Cada evento contém data UTC, serviço, operação, região, resultado, HTTP status,
código AWS, request ID e número de retries, quando fornecidos pelo SDK. As
chamadas ligadas a uma conexão ou source incluem seus IDs internos. Em falhas,
o evento também conserva `Error.Message` redigida e limitada a 1.200 caracteres.
Assim, um erro tardio pode ser correlacionado pelo request ID, horário e source
sem repetir uma operação potencialmente cara, como a criação de um restore.

Não são armazenados parâmetros da requisição, corpo de respostas bem-sucedidas,
credenciais STS, conteúdo de objetos ou URLs assinadas. O retorno completo de
`ListObjectsV2` ou `GetObject`, por exemplo, não é adequado para o log: pode
conter dados sensíveis e aumentar o volume em muitos gigabytes. Os resultados
operacionais necessários continuam nos registros persistentes de inventário,
waves e tarefas. O log fornece a evidência HTTP/AWS da chamada, não uma cópia
integral do payload.

A retenção segue a configuração dos logs do host. Para análise posterior, gere
um bundle que cubra o horário do incidente antes de a retenção local expirar.
O registro é melhor esforço: falha do destino de logs não interrompe uma
transferência em andamento. Por isso, esta trilha não deve ser confundida com
um ledger transacional de conformidade.
