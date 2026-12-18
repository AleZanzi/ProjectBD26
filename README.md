# Yelp User & Location Review Analysis

Big Data course (81932), University of Bologna. Progetto d'esame A.Y. 2026/27.

Il progetto analizza il comportamento di diverse fasce di utenti Yelp nelle varie aree geografiche, e confronta due implementazioni Spark/Scala dello stesso job (una non ottimizzata e una ottimizzata) eseguite su un cluster AWS EMR.

- *Dataset*: [Yelp Open Dataset](https://www.kaggle.com/datasets/yelp-dataset/yelp-dataset) (review, user, business), arricchito per superare i 5 GB.
- *Job*: conteggio delle recensioni per utente, classificazione in fasce, join con le attività commerciali, aggregazione per stato/città/fascia.
- *Obiettivo della valutazione*: capire **dove** e **perché** la versione ottimizzata è più veloce, usando execution plan e Spark History.

## Index

- [1. Dataset](#1-dataset)
  - [Colonne usate](#colonne-usate)
  - [Arricchimento](#arricchimento)
  - [Sample](#sample)
- [2. Il job](#2-il-job)
- [3. Le due versioni](#3-le-due-versioni)
- [Struttura del progetto ed esecuzione](#struttura-del-progetto-ed-esecuzione)
- [4. Setup sperimentale](#4-setup-sperimentale)
- [5. Analisi delle history](#5-analisi-delle-history)
  - [Tempi](#tempi)
  - [Dove si guadagna](#dove-si-guadagna)
  - [DAG e shuffle](#dag-e-shuffle)
  - [Schema esplicito](#schema-esplicito)
  - [Lettura unica di review](#lettura-unica-di-review)
  - [Broadcast join](#broadcast-join)
  - [AQE e shuffle partitions](#aqe-e-shuffle-partitions)
  - [Skew e spill](#skew-e-spill)
  - [La cache: un tentativo scartato](#la-cache-un-tentativo-scartato)
  - [Scalabilità](#scalabilità)
  - [Cosa non ha funzionato e limiti](#cosa-non-ha-funzionato-e-limiti)
- [6. Risultati dell'analisi](#6-risultati-dellanalisi)
- [7. Conclusioni](#7-conclusioni)

## 1. Dataset

I file originali sono in formato JSON Lines:

| File | Dimensione JSON | Righe (circa) | Contenuto |
|---|---|---|---|
| `yelp_academic_dataset_review.json` | 5,0 GiB | 7 milioni | recensioni (testo, stelle, data, utente, attività) |
| `yelp_academic_dataset_user.json` | 3,2 GiB | 2 milioni | profilo e statistiche degli utenti |
| `yelp_academic_dataset_business.json` | 114 MiB | 150 mila | attività: città, stato, categorie |

**Download del dataset completo**: [pagina Kaggle](https://www.kaggle.com/datasets/yelp-dataset/yelp-dataset) · [link diretto (zip)](https://www.kaggle.com/api/v1/datasets/download/yelp-dataset/yelp-dataset). I tre JSON vanno messi in `datasets/raw/`; i CSV usati dal job si ottengono con gli script descritti sotto (conversione e arricchimento).

Le recensioni totali nel risultato del job sono 69.902.470: se ogni recensione supera i due join (come nel sample), le recensioni originali sono 6.990.247, cioè 10 volte meno.

Il vincolo del corso (almeno 5 GB) riguarda il dataset effettivamente usato. Quasi tutto il peso dei JSON sta in `text` (review) e `friends` (user): convertendo in CSV solo le colonne utili, i file pesano circa 750 MB (627 + 104 + 19 MB), cioè **molto meno di 5 GB**. Per questo i dati sono stati successivamente arricchiti.

### Colonne usate

Nei CSV sono state tenute solo le colonne utili al job (schema esplicito in `Schemas.scala`); `text`, `friends`, `compliment_*`, `attributes`, `hours`, indirizzi e coordinate sono state scartate in fase di conversione.

| File | Colonne nel CSV | Colonne usate dal job |
|---|---|---|
| `review.csv` | `review_id`, `user_id`, `business_id`, `stars`, `date` | `user_id`, `business_id`, `stars` |
| `user.csv` | `user_id`, `review_count`, `yelping_since`, `average_stars`, `fans`, `elite` | `user_id`, `elite` |
| `business.csv` | `business_id`, `name`, `city`, `state`, `stars`, `review_count`, `is_open`, `categories` | `business_id`, `state`, `city` |

Le colonne in più nei CSV (per esempio `review_count`, `categories`) sono volutamente lasciate: entrambe le versioni partono dagli stessi file, e il confronto mostra che cosa cambia quando si dichiara esplicitamente solo ciò che serve.

### Arricchimento

Lo script `enrich_data.py` replica **10 volte** `user.csv` e `review.csv` e copia `business.csv`, il quale rimane invariato.

- In ogni copia `i` (da 0 a 9) cambiano gli identificativi: `review_id` e `user_id` diventano `<id>_<i>`; `business_id` non cambia.
- Esempio: la recensione `r1` dell'utente `u1` sull'attività `b1` diventa `r1_0`/`u1_0`/`b1`, `r1_1`/`u1_1`/`b1`, ..., `r1_9`/`u1_9`/`b1`.
- **Perché cambiare gli ID.** Replicando solo le righe, un utente con 3 recensioni ne avrebbe avute 30 e sarebbe passato da *occasional* a *power*. Con ID nuovi ogni copia dell'utente ha le stesse recensioni dell'originale, quindi la distribuzione delle fasce non cambia.
- Lo script legge il file originale una volta per copia, quindi usa pochissima memoria.
- L'uso di dati replicati per superare i 5 GB è stato concordato con il docente.

Comandi per ricostruire il dataset usato dal job (dalla cartella principale):

```
python scripts/json_to_csv.py review   datasets/raw/yelp_academic_dataset_review.json   datasets/raw/review.csv
python scripts/json_to_csv.py user     datasets/raw/yelp_academic_dataset_user.json     datasets/raw/user.csv
python scripts/json_to_csv.py business datasets/raw/yelp_academic_dataset_business.json datasets/raw/business.csv
python scripts/enrich_data.py datasets/raw datasets/enriched 10
```

| File | Dimensione |
|---|---|
| `review.csv` | 6,3 GiB |
| `user.csv` | 1,0 GiB |
| `business.csv` | 18,4 MiB |
| **Totale** | **circa 7,3 GiB (7,9 GB)** |

Conseguenze da tenere presenti:

- Il risultato è prevedibile: in ogni gruppo le recensioni sono **10 volte di più**, mentre la **media delle stelle non cambia**. Per questo i **volumi assoluti** dell'analisi vanno letti come gonfiati, mentre medie e proporzioni sono interpretabili.
- La replica aumenta il volume ma **non la varietà** dei dati: il numero di attività, di città e di stati resta quello originale.
- Con il dataset arricchito la tabella `business` (18 MiB) resta molto piccola rispetto alle altre: è lo scenario tipico in cui conviene un broadcast join.

### Sample

Per lo sviluppo e il debug è stato creato un sample di **9,25 MB** (requisito delle direttive: <10 MB):

- gli utenti sono campionati in modo deterministico (hash di `user_id`) e di ogni utente vengono tenute **tutte** le recensioni: così le relazioni tra tabelle restano coerenti e le tre fasce risultano popolate;
- 53.408 recensioni, 15.077 utenti, 30.168 attività, 17 stati;
- ogni recensione trova il suo utente e la sua attività (53.408 righe dopo i due join);
- si rigenera con `python scripts/create_sample.py` (legge `datasets/raw/*.csv`); la verifica è nel notebook `02_sample_preparation`.

## 2. Il job

Il job lavora in quattro passi:

1. **Recensioni per utente.** `groupBy(user_id)` con `count(*)`: primo shuffle.
2. **Fasce di attività.** Join con `user` e classificazione in base al numero di recensioni:
   - `occasional`: fino a 5
   - `regular`: da 6 a 20
   - `power`: più di 20

   Si aggiunge anche `elite_status`: *elite* se la colonna `elite` dell'utente contiene almeno un anno, altrimenti *non_elite*.
3. **Località.** Ogni recensione viene unita al profilo del suo autore (fascia e stato elite) e, tramite `business_id`, alla città e allo stato dell'attività recensita. Città e stato vengono ripuliti con `trim`: nel dato di origine alcune città hanno spazi finali (`"Tucson "`) e senza pulizia formerebbero gruppi separati.
4. **Aggregazione finale.** `groupBy(state, city, band, elite_status)` con `count(*)` e `round(avg(stars), 4)`.

Output: una riga per ogni combinazione di `state, city, band, elite_status`, con `num_reviews` e `avg_stars`. Le regole di classificazione (fascia e stato elite) sono in `Bands.scala`, condivise dalle due versioni. Il piano contiene 6 shuffle nella versione base e 3 nella ottimizzata (requisito delle direttive: almeno 2, escluso il sort).

## 3. Le due versioni

Le due versioni (`JobUnoptimized.scala` e `JobOptimized.scala`) calcolano lo stesso risultato. Sono lanciate dallo stesso main (`YelpApp.scala`), che riceve la versione come primo argomento.

| Aspetto | Non ottimizzata | Ottimizzata |
|---|---|---|
| Schema dei CSV | `inferSchema=true` (una lettura in più per ogni file) | schema esplicito (`Schemas.scala`) con `enforceSchema=false` |
| Colonne | tutte, selezione lasciata a Spark | `select` anticipato delle sole colonne utili |
| Letture di `review` | 2 (conteggio per utente e join) | **1** |
| Join con `business` | shuffle (broadcast disattivato: `autoBroadcastJoinThreshold=-1`) | `broadcast(businesses)` e soglia a 50 MB |
| Partizionamento su `user_id` | ricalcolato per ogni operazione | fatto una volta e riusato da pre-aggregazione, window e join |
| AQE | disattivato | attivo |
| Shuffle partitions | 200 (default) | 64, configurabile con `--conf spark.yelp.partitions=<n>` |
| Shuffle nel piano | 6 | 3 |
| Cache | no | provata in v1 e **rimossa** (vedi [la cache](#la-cache-un-tentativo-scartato)) |

La versione base disattiva AQE e il broadcast automatico (che in Spark 4 sarebbero attivi di default) per misurare il piano "statico" che Spark sceglie per il codice scritto in modo diretto: così l'effetto di ogni scelta della versione ottimizzata si vede nelle history.

### Come funziona la versione ottimizzata

Nella base `review` (6,3 GiB) viene letta due volte: una per contare le recensioni di ogni utente, una per il join finale. La versione ottimizzata la legge **una volta sola**:

1. **Broadcast join** di `review` con `business` (18 MiB): ogni recensione riceve subito città e stato, senza shuffle. Il join è *left* e una colonna `found` marca le attività trovate: eventuali recensioni senza attività contano comunque per la fascia dell'utente, come nella base.
2. **Ripartizionamento su `user_id`** e pre-aggregazione per `(user_id, state, city)`: numero di recensioni, somma e conteggio delle stelle. È l'unico shuffle di `review`.
3. **Totale per utente con una window** su `user_id`: i dati sono già partizionati per utente, quindi serve solo un ordinamento locale, nessuno shuffle. Dal totale si ricava la fascia.
4. **Join con `user`**: si ridistribuisce solo `user` (lo stato elite è calcolato prima del join, quindi viaggia una stringa corta); l'altro lato è già partizionato su `user_id`.
5. **Aggregazione finale** per `state, city, band, elite_status`, con media = somma delle stelle / conteggio.

La media calcolata come somma / conteggio coincide esattamente con `avg()` della base perché le stelle sono valori interi (1–5): le somme in `double` sono esatte, indipendentemente dall'ordine.

Le altre ottimizzazioni:

- **Schema esplicito.** Con `inferSchema` Spark deve scandire i file una volta in più solo per dedurre i tipi.
- **Select anticipato.** Rende esplicite le colonne usate (ma Spark applicava già questa potatura: vedi [Cosa non ha funzionato](#cosa-non-ha-funzionato-e-limiti)).
- **AQE.** Riduce a runtime il numero di partizioni quando i dati si restringono (nell'aggregazione finale restano poche righe).
- **Shuffle partitions a 64.** Con ~7 GB di dati, 8 partizioni (valore usato nello sviluppo sul sample) sarebbero troppo grandi per executor da pochi GB; il valore 64 è stato confermato da un confronto con 16, 32 e 128 partizioni (vedi [AQE e shuffle partitions](#aqe-e-shuffle-partitions)). Il valore si cambia al lancio senza ricompilare.

### Prima iterazione (v1)

La prima versione ottimizzata (v1, codice al commit `c41f355`) aveva solo le ottimizzazioni di lettura e configurazione: schema esplicito, select, broadcast di `business`, AQE e 64 partizioni, ma leggeva ancora `review` due volte. Le sue history hanno mostrato che, tolta l'inferenza dello schema, il costo principale rimasto era la doppia scansione di `review`, e hanno portato alla versione attuale. Della v1 è conservata solo la history del tentativo con la cache (`history/v1/`), discusso nella [sezione 5](#la-cache-un-tentativo-scartato).

### Controlli di correttezza

`Validation.scala` controlla il risultato: chiavi uniche, nessuna recensione persa (il totale coincide con le recensioni che trovano utente e attività), identificativi unici e medie valide. Lancia job aggiuntivi, quindi è attivo per default solo in locale; su AWS si attiva con `--conf spark.yelp.validate=true`. Il confronto riga per riga tra tutti gli output è nel notebook `05_results_validation`.

## Struttura del progetto ed esecuzione

```text
.
├── datasets/
│   ├── sample/              # sample di sviluppo (<= 10 MB)
│   ├── raw/                 # JSON originali e CSV convertiti (non versionati)
│   └── enriched/            # dataset completo arricchito (non versionato)
├── history/                 # event log delle esecuzioni su AWS (zip); v1/ = tentativo con la cache
├── results/                 # output scaricati da S3 e grafici
├── scripts/                 # conversione JSON -> CSV, sample, arricchimento, step EMR (aws_steps.sh)
├── src/main/python/         # notebook di sviluppo e analisi (01-07)
└── src/main/scala/yelp/     # applicazione Spark (YelpApp, JobUnoptimized, JobOptimized, Bands, Schemas, Validation)
```

### Notebook

| Notebook | Contenuto |
|---|---|
| `01_data_understanding` | schema, qualità delle chiavi, stelle, città da ripulire, fasce, skew |
| `02_sample_preparation` | conversione, verifica del sample, prova dell'arricchimento |
| `03_unoptimized_job` | job non ottimizzato in PySpark sul sample, piano e output |
| `04_optimized_job` | job ottimizzato in PySpark sul sample, piano e output |
| `05_results_validation` | confronto esatto di tutti gli output (notebook, Scala locale, AWS) |
| `06_performance_analysis` | metriche dagli event log delle history |
| `07_results_analysis` | grafici e interpretazione dei risultati sul dataset completo |

### Esecuzione in locale (Dev Container)

```
./gradlew
spark-submit --master "local[2]" --class yelp.YelpApp build/libs/ProjectBD26.jar unoptimized local sample
spark-submit --master "local[2]" --class yelp.YelpApp build/libs/ProjectBD26.jar optimized   local sample
```

Gli output vanno in `output/sample/<unoptimized|optimized>/`; in locale i controlli di `Validation.scala` sono attivi.

### Esecuzione su AWS EMR

```
spark-submit --deploy-mode cluster --class yelp.YelpApp \
  [--num-executors 3 --executor-cores 2 --executor-memory 2g --conf spark.dynamicAllocation.enabled=false] \
  [--conf spark.yelp.partitions=64] \
  s3://<bucket>/ProjectBD26.jar <unoptimized|optimized> remote <sample|full>
```

Gli output vanno in `s3://<bucket>/output/<sample|full>/<job>/`: per i notebook 05 e 07 si scaricano in `results/aws/<sample|full>/<job>/`. Tutte le esecuzioni dei test si lanciano come step EMR con `bash scripts/aws_steps.sh <cluster_id>`.

## 4. Setup sperimentale

Cluster EMR (release `emr-spark-8.1.0`) su AWS Academy: 1 nodo master e 2 nodi core, tutti `m4.large` (2 vCPU, 8 GB). Dataset e JAR su S3, applicazione in `--deploy-mode cluster`. Tutte le esecuzioni sono state lanciate nella stessa sessione, in sequenza, con `scripts/aws_steps.sh`.

| Configurazione | Risorse |
|---|---|
| **A** (default EMR) | 1 executor, 4 core, 4,2 GB, allocazione dinamica: lavora un solo nodo core (4 core dichiarati su 2 vCPU) |
| **B** | 3 executor, 2 core, 2 GB (`--num-executors 3 --executor-cores 2 --executor-memory 2g`, allocazione dinamica disattivata): usa entrambi i nodi core |

| Esecuzioni | Configurazione | Scopo |
|---|---|---|
| base e ottimizzata sul sample | B | verifica su AWS |
| base e ottimizzata sul completo, **3 ripetizioni** alternate | B | confronto principale, con media e variabilità |
| ottimizzata con 16, 32, 128 partizioni | B | scelta del numero di partizioni |
| ottimizzata con `spark.yelp.validate=true` | B | correttezza sul completo (esclusa dai tempi) |
| base e ottimizzata sul completo | A | scalabilità |

Le history sono in `history/` (14 file), più quella del tentativo con la cache in `history/v1/`. Tutte le tabelle seguenti sono calcolate dagli event log nel notebook `06_performance_analysis`.

**Equivalenza dei risultati.** Il notebook `05_results_validation` confronta riga per riga tutti gli output (notebook, Scala locale, AWS): **identici** sul sample (2046 righe) e sul dataset completo (6736 righe). L'esecuzione con i controlli attivi conferma su AWS 69.902.470 recensioni, nessuna persa, chiavi e identificativi unici (`results/aws/validation_full_stdout.gz`).

## 5. Analisi delle history

### Tempi

Durata dell'applicazione sul dataset completo (configurazione B: media ± deviazione standard di 3 ripetizioni):

| | Base | Ottimizzata | Variazione |
|---|---|---|---|
| Configurazione B | 343,1 ± 5,8 s | 171,6 ± 2,2 s | **−50% (2,0×)** |
| Configurazione A | 530,6 s | 264,5 s | −50% (2,0×) |
| Sample (B) | 78,2 s | 45,5 s | −42% |

La variabilità tra le ripetizioni è sotto il 2% della media: la differenza tra le versioni è molto più grande del rumore. Sul sample i tempi sono dominati dall'avvio e dai costi fissi, quindi non misurano le ottimizzazioni. Per confronto, la v1 ottimizzata (una sola esecuzione) impiegava circa 210 s in configurazione B: la lettura unica di `review` toglie un altro 18% circa.

### Dove si guadagna

Ogni esecuzione divisa in fasi, dagli orari degli stage (prima ripetizione, configurazione B):

| Fase | Base | Ottimizzata |
|---|---|---|
| Avvio dell'applicazione | ~17 s | ~20 s |
| Inferenza dello schema | ~102 s (6 job di lettura) | 0 |
| Scansioni dei file | ~115 s (2 letture di `review` in parallelo, `user`, `business`) | ~22 s (`user` e broadcast di `business`) + ~66 s (unica lettura di `review`) |
| Coda: join, aggregazioni, scrittura | ~99 s | ~62 s |
| **Totale** | **337 s** | **172 s** |

| Metrica | Base | Ottimizzata | Variazione |
|---|---|---|---|
| Input letto | 21,05 GiB | 7,37 GiB | −65% |
| Shuffle write | 5,83 GiB | 2,85 GiB | −51% |
| Job / stage / task | 7 / 13 / 784 | 5 / 5 / 136 | |
| Tempo totale dei task | 1815 s | 844 s | −53% |
| Spill | 0 | 0 | |

L'input letto spiega gran parte del guadagno: la base legge `review` tre volte (inferenza + 2 nella query) e `user` due volte, l'ottimizzata legge ogni file una sola volta.

### DAG e shuffle

| Shuffle (MiB scritti) | Base | Ottimizzata |
|---|---|---|
| `review` su `user_id` per il conteggio (con aggregazione parziale) | 915 | – |
| `review` su `user_id` per il join | 3036 | 2414 (già con città e stato) |
| `user` su `user_id` | 504 | 493 |
| risultato del join su `business_id` | 1494 | – |
| `business` su `business_id` | 5 | – (broadcast) |
| aggregazione finale | 12 | 13 |
| **Totale** | **5966** | **2920** |

La base ha 6 `Exchange` nel piano, l'ottimizzata 3. Nell'ottimizzata `review` viene ridistribuita una sola volta su `user_id`, e quel partizionamento viene riusato dalla pre-aggregazione, dalla window e dal join con `user` (nel piano tra l'`Exchange` e la `Window` c'è solo un `Sort` locale).

### Schema esplicito

Con `inferSchema` la base esegue, prima della query, sei job che leggono `review.csv` (circa 75 s) e `user.csv` (circa 19 s), più `business.csv`: circa **102 s**, quasi un terzo dell'esecuzione. Con lo schema esplicito questa fase non esiste. È un'ottimizzazione che vale per qualunque lettura di CSV di queste dimensioni.

### Lettura unica di review

È l'ottimizzazione strutturale del job. Nella base le due letture di `review` (6,3 GiB ciascuna) girano in parallelo e occupano circa 115 s; nell'ottimizzata l'unica lettura dura circa 66 s e produce direttamente i dati già arricchiti con città e stato. Il risultato:

- una scansione di `review` in meno (−6,3 GiB di input);
- niente shuffle separato per il conteggio per utente: il totale si ottiene con una window sui dati già partizionati;
- la media si calcola da somme e conteggi pre-aggregati, con risultato identico (stelle intere, somme esatte).

### Broadcast join

`business` (3 colonne, 18 MiB) viene inviata a tutti gli executor e unita a `review` durante la lettura. Sparisce lo stage più costoso della coda della base, quello che ridistribuisce per `business_id` il risultato del join con gli utenti (1,5 GiB di shuffle, circa 64 s).

### AQE e shuffle partitions

- Nella base l'aggregazione finale ha **200 task** per 6736 righe di output e scrive 200 file (circa 12 s); nell'ottimizzata AQE accorpa le partizioni e lo stage finale ha **7 task** (circa 2 s).
- Confronto sul numero di partizioni (ottimizzata, configurazione B):

| Partizioni | Durata | Task totali | Shuffle letto per task (mediana) | Spill |
|---|---|---|---|---|
| 16 | 179,6 s | 89 | 187 MiB | **2,1 GiB** |
| 32 | 170,6 s | 103 | 92 MiB | 0 |
| 64 | 171,6 ± 2,2 s | 136 | 45 MiB | 0 |
| 128 | 174,5 s | 197 | 22 MiB | 0 |

Con 16 partizioni i task sono troppo grandi per la memoria degli executor e compare lo spill; con 128 il costo dei task in più supera il beneficio. 32 e 64 sono equivalenti entro la variabilità misurata: **64** è stato mantenuto perché lascia più margine di memoria (task da ~45 MiB).

### Skew e spill

- **Skew**: nello stage principale dopo lo shuffle (64 task) ogni task legge 45,4 MiB in mediana e 45,8 MiB al massimo: i dati sono distribuiti uniformemente su `user_id`. Alcuni task durano di più (massimo 17,6 s contro 4,8 s di mediana) a parità di dati, quindi la causa non sono le chiavi (probabilmente nodo o GC).
- **Spill**: nessuno in tutte le esecuzioni, tranne l'ottimizzata con 16 partizioni.

### La cache: un tentativo scartato

La v1 ottimizzata faceva `reviews.cache()`, perché `review` veniva letta due volte. Risultato (configurazione A): **509,7 s**, contro i 367,8 s della stessa v1 senza cache e i 264,5 s della versione attuale. Nella history (`history/v1/`):

- gli stage che costruiscono la cache durano circa 180–210 s prima che parta qualunque shuffle;
- ogni executor ha circa 2,1 GiB di memoria per esecuzione e cache insieme, mentre i dati da tenere sono circa 3,2 GiB: non stanno in memoria;
- il tempo di GC sale a 45,9 s (12,6 s nella versione attuale).

Leggere `review` una volta sola (versione attuale) risolve lo stesso problema senza occupare memoria.

### Scalabilità

| | A (1 executor) | B (3 executor) | Speedup B/A |
|---|---|---|---|
| Base | 530,6 s | 343,1 s | 1,55× |
| Ottimizzata | 264,5 s | 171,6 s | 1,54× |

- Il guadagno dell'ottimizzata è lo stesso in entrambe le configurazioni (−50%): le ottimizzazioni riducono il *lavoro* da fare e non dipendono dalle risorse.
- Aggiungere executor accelera allo stesso modo le due versioni (circa 1,55×).

### Cosa non ha funzionato e limiti

- **Il `select` anticipato non cambia il piano.** Anche nella base, dove le colonne non sono selezionate a mano, il piano mostra che Spark legge solo quelle necessarie (`ReadSchema: struct<user_id, business_id, stars>` per `review`): Catalyst applica il *column pruning* da solo. Per un CSV, inoltre, le colonne scartate vengono comunque lette dal disco, perché il formato è testuale e a righe.
- **La cache** è stata controproducente (vedi sopra).
- **Il costo dominante resta la lettura di `review.csv`** (6,3 GiB di testo, circa 66 s): un formato colonnare lo ridurrebbe, ma sposterebbe il costo in una fase di conversione.
- **Lo stage iniziale di `business`** (18 MiB) dura circa 21 s, molto più di quanto giustifichi la dimensione: è dominato dalla latenza di avvio degli executor e di S3, ed è in parallelo con la lettura di `user`.
- **Misure su un cluster piccolo, in una sola sessione.** Le ripetizioni riguardano solo la configurazione B; la configurazione A e il confronto sulle partizioni sono esecuzioni singole. Con nodi `m4.large` e più core dichiarati che vCPU disponibili (4 su 2 nella A, 6 su 4 nella B), il confronto tra configurazioni è indicativo.

## 6. Risultati dell'analisi

Il job risponde alla domanda di partenza (come si comportano le fasce di utenti nelle diverse aree geografiche); i dettagli e i grafici sono nel notebook `07_results_analysis`. In sintesi:

- gli utenti **elite** assegnano in media circa 3,97 stelle contro 3,68 dei non elite, in tutti gli stati e in tutte le fasce;
- il gruppo più numeroso (circa 40% delle recensioni) è quello dei *non elite occasionali*, ed è anche quello con la media più bassa;
- il tipo di utente conta più dell'area geografica: la quota di power user di una città non è correlata con la media delle stelle.

Due note sui dati: nella v1 l'output conteneva 122 chiavi duplicate, dovute a città con spazi iniziali o finali nel file `business.csv` (il writer CSV di Spark li rimuove in scrittura); la versione finale applica `trim` e ogni chiave è unica. A causa dell'arricchimento, i volumi assoluti sono multipli di 10 e non vanno letti come numeri reali.

## 7. Conclusioni

- Le due versioni producono **lo stesso risultato**, verificato riga per riga su sample e dataset completo e con i controlli di `Validation.scala` su AWS.
- La versione ottimizzata è **2 volte più veloce** sul dataset completo (343 → 172 s, −50%), con una variabilità tra ripetizioni sotto il 2%, e il guadagno è lo stesso con risorse diverse.
- Il guadagno viene dalla **lettura dei dati**: lo schema esplicito elimina circa 100 s di inferenza, e la lettura unica di `review` toglie una scansione da 6,3 GiB. In totale l'input letto scende del 65%.
- La **struttura del piano** fa il resto: broadcast di `business` e partizionamento su `user_id` riusato dimezzano lo shuffle (5,8 → 2,9 GiB) e portano gli stage da 13 a 5.
- **64 partizioni** sono una scelta confermata dalle misure: meno partizioni causano spill, di più aggiungono costo senza beneficio.
- Il **select anticipato** non ha un effetto misurabile (Spark lo fa già da solo) e la **cache** è stata controproducente: entrambe sono state verificate sulle history e non sono presentate come ottimizzazioni riuscite.
