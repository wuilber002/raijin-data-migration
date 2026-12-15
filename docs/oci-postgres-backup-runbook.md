# Backups PostgreSQL no OCI — operação e recuperação

Este procedimento descreve a implementação BKP-OCI-01; não significa que uma
instância já tenha sido atualizada ou que seu bucket e permissões foram testados.
O dump lógico contém o banco do Raijin, não um backup integral do boot volume,
WAL, configurações do host ou secrets. Mantenha proteção separada para a VM.

## Pré-requisitos

- Bucket no OCI Object Storage, região correta, conectividade de rede e
  identidade da instância autorizada no compartment e bucket. O namespace é
  obtido pela própria identidade; não é informado na tela.
- O administrador IAM deve revisar permissões necessárias para `GetBucket`,
  criação e leitura de objetos e multipart. Em particular, a Oracle lista
  `OBJECT_CREATE` e `OBJECT_OVERWRITE` para criar/enviar/confirmar multipart,
  `OBJECT_READ` para a leitura de verificação e `OBJECT_DELETE` para abortar
  multipart; o teste de leitura da interface não prova essas permissões.
  Restrinja bucket, prefixos, rede e principal; não conceda `manage object-family`
  amplamente. A política de lifecycle é configurada separadamente pelo cliente.
- Separe prefixos não sobrepostos para `automatic`, `update` e `restore`, com
  regras de retenção adequadas no bucket. A regra para multipart não confirmado
  deve ser avaliada separadamente; um erro antes de receber o upload ID pode
  deixar partes não confirmadas sem identificação disponível ao Raijin.
- Planeje espaço local temporário para o dump e para um eventual download de
  restauração. Não remova a reserva ou o limite de espaço sem avaliação própria.
- Para proteção contra erro, comprometimento ou corrupção, avalie versionamento,
  retenção imutável, controle de acesso independente e uma cópia adicional.
  O SHA-256 registrado no mesmo bucket detecta discrepâncias acidentais, mas
  não autentica dados contra alguém capaz de alterar objeto e metadados.

Referências oficiais: [permissões Object Storage](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/objectstoragepolicyreference.htm),
[lifecycle](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/usinglifecyclepolicies.htm) e
[multipart](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/usingmultipartuploads.htm).

## Configuração e validação

Após instalar a versão que contém BKP-OCI-01, entre em Configurações → Backup.
Atualize a lista de buckets, selecione o bucket, configure os três prefixos e o
cron/fuso e salve. A região é obtida a partir do OCID no inventário e confirmada
pelo OCID retornado na consulta ao bucket; não é escolhida pelo operador. Se a
listagem por endpoint privado não fornecer OCID, o Raijin consulta apenas o bucket
selecionado e identifica a região pelo OCID retornado. Se o OCID não contiver uma
região reconhecida, se o nome for ambíguo ou se o endpoint
retornar outro bucket, a configuração fica bloqueada. A verificação consulta namespace e
bucket, mas não escreve no bucket e não comprova permissão de upload. A opção
de executar agora solicita um backup do tipo automático mesmo que a agenda
esteja desativada; acompanhe seu estado até `SUCCEEDED` e verifique o objeto.
O seletor usa o inventário OCI e desabilita buckets associados a sources,
indicando seus projetos. A seleção e a gravação exigem um bucket ativo e não
associado no momento da configuração. Atualize o inventário se o bucket recém-criado
não aparecer; o cadastro não impede uma associação posterior desse bucket a uma source.

Uma atualização posterior não será admitida sem configuração válida. O backup
pré-atualização deve ser criado, enviado e relido antes de checkout/build,
inclusive em rollout seletivo. A instalação inicial desta funcionalidade a
partir de uma versão anterior ainda depende do procedimento de backup anterior:
ela não pode exigir uma configuração que a versão instalada ainda não possui.

Desativar a agenda não cancela uma execução em andamento, não remove arquivos
e não desativa o backup pré-atualização nem o pré-restauração. O timer do host
consulta a agenda uma vez por minuto; ocorrências perdidas são agrupadas.
Em manutenção, backups automáticos aguardam; os obrigatórios da atualização
e da restauração têm seu próprio fluxo. O lock do host serializa os backups.

O backup é gravado em `backup-staging`, inspecionado com `pg_restore --list`,
enviado, relido integralmente e comparado em tamanho/SHA-256. Só o arquivo
específico novo é removido após a verificação remota. Falhas anteriores a essa
remoção preservam o arquivo de staging; se a gravação final do estado falhar
depois da remoção, investigue o objeto remoto e a execução, sem presumir sucesso.
Os dumps antigos em `backups` não são objeto da nova retenção.

## Download e restauração assistida

O operador deve selecionar região, bucket e objeto de forma independente e
confirmar que pertencem à instância correta. No host instalado, o download é
separado da restauração e não sobrescreve nenhum arquivo:

```bash
sudo raijin-download-postgres-backup --region REGIAO --bucket BUCKET --object OBJETO
```

O comando mostra o caminho local gerado. `VERIFIED` comprova igualdade com os
metadados armazenados, não confiabilidade contra alterações maliciosas nem uma
restauração integral. Valide o arquivo em ambiente isolado e revise impacto em
filas, workers e objetos externos antes de qualquer substituição. O comando de
restauração existente exige confirmação explícita e cria outro backup antes de
substituir o banco. Sua execução pode retroceder o estado de tarefas enquanto
os objetos na AWS/OCI permanecem como estão; coordenação operacional é essencial.

Em falha antes de iniciar a substituição do banco, os writers anteriormente
ativos são reiniciados quando possível. Depois de iniciada a substituição, eles
permanecem parados em caso de falha. Não repita uma restauração sem investigar.

## Execução interrompida

Não marque uma execução como interrompida apenas porque o heartbeat envelheceu.
O helper assistido `raijin-recover-backup-execution` exige ID exato e atestação
do horário em que o processo proprietário foi confirmado encerrado. Ele bloqueia
se detectar lock de backup/atualização, container de backup, `pg_dump` ou
`pg_restore` ativo. Primeiro rode sem `--apply` para obter a prévia e o hash;
após confirmar manualmente que não restou nenhum processo ou SDK órfão, repita
com `--apply --confirm HASH`. O helper revalida o estado, não remove arquivos
locais nem objetos remotos e não comprova que uma chamada OCI ambígua falhou.

Um rollback para uma revisão anterior pode não compreender o novo timer. O
dispatcher se recusa a executar o script legado a cada minuto; o serviço informa
erro até a agenda legada ser reconciliada pelo operador. O downloader é mantido
separado do código da release ativa, mas ainda precisa de imagem Raijin com SDK
OCI, identidade e rede funcionais. Para desastre completo da VM, prepare e teste
um ambiente de recuperação independente com acesso ao bucket e às chaves.
