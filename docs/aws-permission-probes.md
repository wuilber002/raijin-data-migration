# Verificações de permissões AWS

O relatório permite iniciar uma verificação por linha ou um conjunto por
source, perfil regional ou projeto. A execução é assíncrona e cada resultado é
guardado separadamente. A interface mostra fila, execução e resultados à medida
que chegam; após reconexão, consulta novamente os estados persistidos. Uma
solicitação repetida para o mesmo teste e contexto reutiliza o trabalho ativo.
Os antigos POSTs síncronos de relatório e retry retornam HTTP 410 para evitar
que uma interface desatualizada dispare, sem aviso, testes do projeto inteiro;
clientes devem atualizar a página ou usar a API de testes assíncronos.

As consultas de localização, listagem e leitura são reais e podem gerar cobrança
de requisições. A leitura usa até um byte de uma amostra segura. Se o discovery
falhou, uma listagem limitada pode encontrar uma amostra; nenhum objeto é criado
e nenhum restore é solicitado. Sem amostra, o resultado é inconclusivo.

As verificações de `s3:PutObject`, `s3:CreateJob` e `iam:PassRole` são **simulações IAM**. Não
executam essas operações nem comprovam o acesso efetivo. A simulação pode exigir
`iam:SimulatePrincipalPolicy`, e não considera automaticamente todas as
políticas de recurso ou de endpoint. A certificação Batch operacional existente
continua separada e exige autorização explícita, pois pode criar recursos e
gerar custos. Veja a [documentação do simulador IAM](https://docs.aws.amazon.com/IAM/latest/UserGuide/access_policies_testing-policies.html).

Os resultados de testes individuais não alteram os relatórios históricos e o
CSV do relatório continua representando o snapshot original. Alterações de
configuração da source, perfil ou conexão usados invalidam suas evidências;
alterações em outras sources não invalidam o resultado. Erros de
rede são inconclusivos, não uma comprovação de acesso negado. As mensagens e
identificadores AWS exibidos passam pelos filtros existentes contra vazamento de
credenciais; nem todo texto bruto retornado pelo SDK é preservado.
Alterações de política feitas diretamente na AWS e a rotação de um Secret OCI
no mesmo OCID não mudam o fingerprint local; nesses casos, execute novamente o
teste para obter evidência atual.
Um botão separado exporta os resultados individuais atuais em CSV, limitado a
1.000 verificações distintas, com aviso caso existam outras.

Para limitar o trabalho admitido, cada conjunto aceita até 1.024 testes; sources
com mais de 50 prefixos devem ser testadas individualmente. Quando o projeto
exceder o limite, execute conjuntos por source ou conexão regional. Ações de
teste seguem o controle administrativo de acesso e não são iniciadas durante a
manutenção. O worker Raikō::Kō processa os testes em unidades independentes.
