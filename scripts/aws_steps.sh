#!/bin/bash
# Aggiunge al cluster EMR tutte le esecuzioni dei test, nell'ordine indicato nel README.
# Gli step vengono eseguiti uno alla volta, nello stesso ordine.
#
# Uso: bash scripts/aws_steps.sh <cluster_id>

CLUSTER=$1
BUCKET=unibo-bd2627-azanzi
JAR=s3://$BUCKET/ProjectBD26.jar

if [ -z "$CLUSTER" ]; then
  echo "Uso: bash scripts/aws_steps.sh <cluster_id>"
  exit 1
fi

# Configurazione A: risorse di default di EMR (nessun parametro)
# Configurazione B: 3 executor da 2 core e 2 GB, senza allocazione dinamica
CONF_B='"--num-executors","3","--executor-cores","2","--executor-memory","2g","--conf","spark.dynamicAllocation.enabled=false"'

# step <nome> <job> <dataset> [argomenti spark-submit aggiuntivi, già tra virgolette] [config A|B]
step() {
  local name=$1 job=$2 dataset=$3 extra=$4 config=${5:-B}
  local args="\"spark-submit\",\"--deploy-mode\",\"cluster\",\"--class\",\"yelp.YelpApp\""
  if [ "$config" = "B" ]; then args="$args,$CONF_B"; fi
  if [ -n "$extra" ]; then args="$args,$extra"; fi
  args="$args,\"$JAR\",\"$job\",\"remote\",\"$dataset\""
  aws emr add-steps --cluster-id "$CLUSTER" --output text --query 'StepIds[0]' --steps \
    "[{\"Name\":\"$name\",\"Type\":\"CUSTOM_JAR\",\"Jar\":\"command-runner.jar\",\"ActionOnFailure\":\"CONTINUE\",\"Args\":[$args]}]"
  echo "  aggiunto: $name"
}

# Fase 1: sample e prima esecuzione sul dataset completo
step "01 unoptimized_sample_v2"   unoptimized sample
step "02 optimized_sample_v2"     optimized   sample
step "03 unoptimized_full_B_v2_r1" unoptimized full
step "04 optimized_full_B_v2_r1"   optimized   full

# Fase 2: ripetizioni, alternando le due versioni
step "05 unoptimized_full_B_v2_r2" unoptimized full
step "06 optimized_full_B_v2_r2"   optimized   full
step "07 unoptimized_full_B_v2_r3" unoptimized full
step "08 optimized_full_B_v2_r3"   optimized   full

# Fase 3: numero di partizioni di shuffle nella versione ottimizzata (64 = esecuzioni r1-r3)
step "09 optimized_full_B_v2_p16"  optimized full '"--conf","spark.yelp.partitions=16"'
step "10 optimized_full_B_v2_p32"  optimized full '"--conf","spark.yelp.partitions=32"'
step "11 optimized_full_B_v2_p128" optimized full '"--conf","spark.yelp.partitions=128"'

# Fase 4: controlli di correttezza sul dataset completo (non usare per i tempi)
step "12 optimized_full_B_v2_validate" optimized full '"--conf","spark.yelp.validate=true"'

# Fase 5: configurazione A (risorse di default di EMR, allocazione dinamica)
step "13 unoptimized_full_A_v2" unoptimized full "" A
step "14 optimized_full_A_v2"   optimized   full "" A

echo
echo "Stato degli step:  aws emr list-steps --cluster-id $CLUSTER --query 'Steps[].[Name,Status.State]' --output table"
