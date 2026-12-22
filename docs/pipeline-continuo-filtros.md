# Filtros do pipeline contínuo

Em **Configurar onda → Nova configuração → Pipeline contínuo**, escolha o limite por wave, retenção, tier, classe S3 e estratégia. Sem filtro, vale o escopo da source e a classe selecionada.

Marque **Ativar filtro de arquivos** e escolha um modo:

- **Importar arquivo**: use a pasta para selecionar o TXT de objetos. O fluxo de discovery pontual, CSV de ausentes e autorização de exclusões continua sendo o da importação de objetos.
- **Especificar prefixo**: digite uma chave relativa ou URI e pressione Enter ou **+**. As sugestões usam o inventário local. Para adicionar vários prefixos, use a pasta e confirme o resumo.

Exemplo de TXT de prefixos (UTF-8, até 8 MiB, uma URI por linha):

```text
s3://meu-bucket/dados/lote-1/
s3://meu-bucket/dados/lote-2/
```

Linhas vazias e comentários iniciados por # são ignorados. Use %25 para um caractere % literal na URI. O prefixo é literal e diferencia maiúsculas de minúsculas. Por exemplo, lote-1 também abrange lote-10; use a barra final para restringir a uma pasta.

O limite é de 2.000 prefixos no total, contando os adicionados manualmente. O Raijin verifica bucket, escopo da source, existência no discovery, duplicações e sobreposições com a lista atual e dentro do arquivo. Se houver rejeições, nenhuma linha será adicionada. O resumo mostra as contagens. Use **Exportar rejeições CSV** para consultar a linha, o prefixo e o motivo de cada rejeição, corrija o TXT e reenvie.

Para salvar com filtro de prefixos, confirme pelo menos um prefixo. Os prefixos são revalidados ao criar a configuração. Essa configuração segue a fila do pipeline contínuo normal; não altera o discovery nem as waves anteriores.
