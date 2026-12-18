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
- [4. Setup sperimentale](#4-setup-sperimentale)
- [5. Analisi delle history](#5-analisi-delle-history)
  - [Tempi](#tempi)
  - [Dove si guadagna](#dove-si-guadagna)
  - [DAG e shuffle](#dag-e-shuffle)
  - [Schema esplicito](#schema-esplicito)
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

Le recensioni totali nel risultato del job sono 69.902.470: se ogni recensione supera i due join (come nel sample), le recensioni originali sono 6.990.247, cioè 10 volte meno.

Il vincolo del corso (almeno 5 GB) riguarda il dataset effettivamente usato. Quasi tutto il peso dei JSON sta in `text` (review) e `friends` (user): convertendo in CSV solo le colonne utili, i file pesano circa 750 MB (627 + 104 + 19 MB), cioè **molto meno di 5 GB**. Per questo i dati sono stati arricchiti (vedi sotto).

### Colonne usate

Nei CSV sono state tenute solo le colonne utili al job (schema esplicito in `Schemas.scala`); `text`, `friends`, `compliment_*`, `attributes`, `hours`, indirizzi e coordinate sono state scartate in fase di conversione.

| File | Colonne nel CSV | Colonne usate dal job |
|---|---|---|
| `review.csv` | `review_id`, `user_id`, `business_id`, `stars`, `date` | `user_id`, `business_id`, `stars` |
| `user.csv` | `user_id`, `review_count`, `yelping_since`, `average_stars`, `fans`, `elite` | `user_id`, `elite` |
| `business.csv` | `business_id`, `name`, `city`, `state`, `stars`, `review_count`, `is_open`, `categories` | `business_id`, `state`, `city` |

Le colonne in più nei CSV (per esempio `review_count`, `categories`) sono volutamente lasciate: entrambe le versioni partono dagli stessi file, e il confronto mostra che cosa cambia quando si dichiara esplicitamente solo ciò che serve.

### Arricchimento

Lo script `enrich_data.py` replica **10 volte** `user.csv` e `review.csv` e copia `business.csv` invariato.

- In ogni copia `i` (da 0 a 9) cambiano gli identificativi: `review_id` e `user_id` diventano `<id>_<i>`; `business_id` non cambia.
- Esempio: la recensione `r1` dell'utente `u1` sull'attività `b1` diventa `r1_0`/`u1_0`/`b1`, `r1_1`/`u1_1`/`b1`, ..., `r1_9`/`u1_9`/`b1`.
- **Perché cambiare gli ID.** Replicando solo le righe, un utente con 3 recensioni ne avrebbe avute 30 e sarebbe passato da *occasional* a *power*. Con ID nuovi ogni copia dell'utente ha le stesse recensioni dell'originale, quindi la distribuzione delle fasce non cambia.
- Lo script legge il file originale una volta per copia, quindi usa pochissima memoria.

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

Per lo sviluppo e il debug è stato creato un sample di **9,25 MB** (limite del corso: 10 MB):

- gli utenti sono campionati in modo deterministico (hash di `user_id`) e di ogni utente vengono tenute **tutte** le recensioni: così le relazioni tra tabelle restano coerenti e le tre fasce risultano popolate;
- 53.408 recensioni, 15.077 utenti, 30.168 attività, 17 stati;
- ogni recensione trova il suo utente e la sua attività (53.408 righe dopo i due join).

## 2. Il job

Il job lavora in quattro passi:

1. **Recensioni per utente.** `groupBy(user_id)` con `count(*)`: primo shuffle.
2. **Fasce di attività.** Join con `user` e classificazione in base al numero di recensioni:
   - `occasional`: fino a 5
   - `regular`: da 6 a 20
   - `power`: più di 20

   Si aggiunge anche `elite_status`: *elite* se la colonna `elite` dell'utente contiene almeno un anno, altrimenti *non_elite*.
3. **Località.** Ogni recensione viene unita al profilo del suo autore (fascia e stato elite) e, tramite `business_id`, alla città e allo stato dell'attività recensita.
4. **Aggregazione finale.** `groupBy(state, city, band, elite_status)` con `count(*)` e `round(avg(stars), 4)`.

Output: una riga per ogni combinazione di `state, city, band, elite_status`, con `num_reviews` e `avg_stars`. Il piano di esecuzione contiene almeno quattro shuffle (requisito del corso: almeno 2, escluso il sort).

## 3. Le due versioni

Le due versioni (`JobUnoptimized.scala` e `JobOptimized.scala`) calcolano lo stesso risultato; cambiano il modo di leggere i dati e la configurazione di Spark.

| Aspetto | Non ottimizzata | Ottimizzata |
|---|---|---|
| Schema dei CSV | `inferSchema=true` (una lettura in più per ogni file) | schema esplicito (`Schemas.scala`) con `enforceSchema=false` |
| Colonne | tutte, selezione lasciata a Spark | `select` anticipato delle sole colonne utili |
| Join con `business` | shuffle (broadcast disattivato: `autoBroadcastJoinThreshold=-1`) | `broadcast(businesses)` e soglia a 50 MB |
| AQE | disattivato | attivo |
| Shuffle partitions | 200 (default) | 64 |
| Cache | no | provata e **rimossa** (vedi [la cache](#la-cache-un-tentativo-scartato)) |

Le ottimizzazioni nel dettaglio:

- **Schema esplicito.** Con `inferSchema` Spark deve scandire i file una volta in più solo per dedurre i tipi.
- **Select anticipato.** Rende esplicite le colonne usate (ma Spark applicava già questa potatura: vedi [Cosa non ha funzionato](#cosa-non-ha-funzionato-e-limiti)).
- **Broadcast join.** `business` è molto piccola: inviarla a tutti gli executor evita lo shuffle di `review` (arricchita con utente) sulla chiave `business_id`.
- **AQE.** Riduce a runtime il numero di partizioni quando i dati si restringono (nell'aggregazione finale restano poche righe).
- **Shuffle partitions a 64.** Con ~7 GB di dati, 8 partizioni (valore usato nello sviluppo sul sample) sarebbero troppo grandi per executor da pochi GB; 64 è stato scelto come punto di partenza e verificato nella history (nessuno spill, circa 70 MiB per task).

Due ottimizzazioni previste in fase di progetto **non hanno dato l'effetto atteso** e sono discusse in [Cosa non ha funzionato](#cosa-non-ha-funzionato-e-limiti): il select anticipato e il riuso del partizionamento su `user_id`.

## 4. Setup sperimentale

Cluster EMR (release `emr-spark-8.1.0`) su AWS Academy: 1 nodo master e 2 nodi core, tutti `m4.large` (2 vCPU, 8 GB). Dataset e JAR su S3, applicazione in modalità `--deploy-mode cluster`.

```
spark-submit --deploy-mode cluster --class yelp.<JobUnoptimized|JobOptimized> \
  s3://<bucket>/ProjectBD26.jar remote <sample|full>
```

Due configurazioni di risorse, entrambe applicate ai due job:

| Configurazione | Risorse | Note |
|---|---|---|
| **A** (default EMR) | 1 executor, 4 core, 4,2 GB (allocazione dinamica) | un solo nodo core fa lavoro: 4 core dichiarati su 2 vCPU |
| **B** | 3 executor, 2 core, 2 GB (`--num-executors 3 --executor-cores 2 --executor-memory 2g`, allocazione dinamica disattivata) | usa entrambi i nodi core |

Esecuzioni:

| Dataset | Job | Configurazione |
|---|---|---|
| sample | base, ottimizzata | A |
| full | base | A, B |
| full | ottimizzata con cache | A |
| full | ottimizzata (senza cache) | A, B |

**Equivalenza dei risultati.** Dopo ogni coppia di esecuzioni l'output dei due job è stato scaricato, privato dell'intestazione, ordinato e confrontato con `diff`: **identico** sul sample (2050 righe) e sul dataset completo (6858 righe). Le history sono nella cartella `history/`.

## 5. Analisi delle history

### Tempi

Durata totale dell'applicazione, dataset completo:

| Esecuzione | Configurazione A | Configurazione B |
|---|---|---|
| Base | 640 s (10,7 min) | 358 s (6,0 min) |
| Ottimizzata con cache | 510 s (8,5 min) | non eseguita |
| **Ottimizzata** | **368 s (6,1 min)** | **210 s (3,5 min)** |
| Ottimizzata vs base | -42% | -41% |

### Dove si guadagna

Per capire da dove vengono i secondi risparmiati, ho diviso ogni esecuzione in tre fasi, usando gli orari dei job e degli stage della history:

- *inferenza*: letture iniziali per dedurre lo schema (solo base);
- *scansioni*: letture di `review.csv` e `user.csv` con relativo shuffle;
- *coda*: tutto ciò che segue l'ultima scansione di `review` (join con `business`, aggregazione finale, scrittura).

| Fase (secondi, circa) | A: base | A: ottimizzata | B: base | B: ottimizzata |
|---|---|---|---|---|
| Inferenza dello schema | 205 | 0 | 108 | 0 |
| Scansioni | 265 | 257 | 131 | 130 |
| Coda | 159 | 99 | 99 | 62 |
| Avvio dell'applicazione | ~10 | ~12 | ~20 | ~18 |
| **Totale** | **640** | **368** | **358** | **210** |

Le conclusioni sono due:

1. **Circa i tre quarti del guadagno vengono dall'inferenza dello schema** (205 s su 272 nella configurazione A; 108 su 148 nella B).
2. La parte restante viene dalla **coda**, che si riduce di circa il 38% in entrambe le configurazioni (159 → 99 s e 99 → 62 s). Le **scansioni** restano praticamente invariate: entrambe le versioni leggono `review.csv` (6,3 GiB) due volte, e quel costo di I/O da S3 non lo riduce nessuna ottimizzazione di questo progetto.

Se si considera solo l'esecuzione della query (senza l'inferenza), l'ottimizzata è più veloce del 16-17% in entrambe le configurazioni: circa 355 s contro 425 s nella A e circa 190 s contro 230 s nella B.

### DAG e shuffle

Dal piano fisico (`explain("formatted")`, confermato nella scheda SQL della history):

| | Base | Ottimizzata |
|---|---|---|
| Exchange (shuffle) nella query | 6 | 4 |
| Broadcast | 0 | 1 (`business`) |
| Join su `user_id` | ShuffledHashJoin | ShuffledHashJoin |
| Join su `business_id` | ShuffledHashJoin (shuffle di entrambi i lati) | BroadcastHashJoin |
| Shuffle write totale | circa 5,85 GiB | circa 4,48 GiB (**-23%**) |
| Passate di lettura di `review.csv` | 3 (inferenza + 2 nella query) | 2 |
| Passate di lettura di `user.csv` | 2 | 1 |

Gli scambi della versione base sono: `review` su `user_id` (per il join), `review` su `user_id` (per il conteggio), `user` su `user_id`, il risultato del join con gli utenti su `business_id`, `business` su `business_id` e infine l'aggregazione finale. Nella versione ottimizzata scompaiono i due scambi su `business_id`.

La differenza maggiore nello shuffle write è nello stage che ridistribuisce il join parziale su `business_id`: circa **1,5 GiB** nella base, **zero** nell'ottimizzata.

### Schema esplicito

Con `inferSchema` la history mostra, prima della query vera e propria, sei job con le letture di `review.csv` (circa 150 s nella configurazione A e 77 s nella B) e di `user.csv` (36 s e 19 s): in totale circa **200 s** nella A e **105 s** nella B. Con lo schema esplicito questa fase non esiste. È di gran lunga l'ottimizzazione più efficace, e non dipende dalla struttura del job: vale per qualunque lettura di CSV di queste dimensioni.

### Broadcast join

Nell'ottimizzata la tabella `business` (3 colonne dopo il `select`, 18 MiB su disco) viene inviata a tutti gli executor con un `BroadcastExchange`, e il join avviene dentro lo stage di aggregazione parziale. Questo elimina il passaggio della base in cui l'intero risultato del join con gli utenti (circa 1,5 GiB) viene ridistribuito per `business_id`, ed è l'origine della riduzione dello shuffle (-23%) e della coda più corta.

### AQE e shuffle partitions

- Nella base lo stage finale ha **200 task** per produrre 6858 righe di output (il piano a 200 partizioni è fisso, perché AQE è disattivato), e ogni task fa pochissimo lavoro: scrive 200 file CSV, uno per partizione.
- Nell'ottimizzata, AQE accorpa le partizioni dopo l'aggregazione finale: lo stage finale ha **5 task** (7 con 3 executor) e dura circa 2 secondi contro i 12-16 s della base.
- Lo stage principale della coda ha 64 task, con circa 4,5 GiB letti dallo shuffle, cioè circa **71 MiB per task**: AQE non accorpa ulteriormente perché le partizioni sono già vicine alla dimensione consigliata.

### Skew e spill

- **Spill**: nessuno (né in memoria né su disco) in tutte le esecuzioni sul dataset completo, base e ottimizzata, configurazioni A e B.
- **Skew sulle chiavi**: nello stage del join dell'ottimizzata (verificato sulla prima history) ogni task legge circa 71,5 MiB (mediana) e 72,0 MiB (massimo), con circa 1,97 milioni di record per task: **non c'è skew nei dati**. Alcuni task durano più della mediana (fino a circa 26 s contro 5,5 s) pur leggendo la stessa quantità di dati: la differenza non dipende quindi dalla distribuzione delle chiavi (la causa non è stata approfondita).

### La cache: un tentativo scartato

La prima versione ottimizzata faceva `reviews.cache()`, perché `review` viene letta due volte (conteggio per utente e join). Risultato: **510 s contro i 368 s della stessa versione senza cache**, cioè 140 s *in più* a causa della cache.

Nella history si vede perché:

- lo stage che costruisce la cache dura circa **181 s** (legge tutto `review.csv`) prima che parta qualunque shuffle;
- ogni lettura dalla cache restituisce circa 3,2 GiB, mentre ogni executor ha circa 2,1 GiB di memoria disponibile per esecuzione e cache insieme: i dati **non stanno in memoria** (livello di storage memoria + disco) e parte di essi finisce probabilmente su disco;
- il tempo di GC dello stage che costruisce la cache è di circa 31 s, contro 4-5 s degli stage di lettura senza cache;
- inoltre, poiché i due consumatori leggono lo stesso risultato, la query attende comunque la costruzione completa della cache prima di procedere.

La cache conviene quando i dati riletti entrano in memoria e sono usati più volte: qui nessuna delle due condizioni è soddisfatta. Rimuovendola, la versione ottimizzata è più semplice e più veloce. La versione finale non la usa; la history con cache è conservata come documentazione di questa prova.

### Scalabilità

Passando dalla configurazione A alla B (da 1 a 3 executor, che usano entrambi i nodi core):

| | A (1 executor) | B (3 executor) | Variazione | Speedup |
|---|---|---|---|---|
| Base | 640 s | 358 s | -44% | 1,8x |
| Ottimizzata | 368 s | 210 s | -43% | 1,75x |

- Il **guadagno dell'ottimizzata sulla base resta stabile** (-42% e -41%): le ottimizzazioni riducono il *lavoro* da fare (niente inferenza, un shuffle in meno, meno dati ridistribuiti) e non dipendono dalla configurazione.
- Aggiungere executor accelera **allo stesso modo** i due job (circa 1,8x): è un effetto delle risorse, indipendente dal codice.
- Lo speedup di 1,8x è coerente con le risorse fisiche: nella A lavora un solo nodo core (2 vCPU), nella B entrambi (4 vCPU), cioè il doppio.

### Cosa non ha funzionato e limiti

- **Il `select` anticipato non cambia il piano.** Nella versione base, dove le colonne non sono selezionate a mano, il piano fisico mostra già che Spark legge solo le colonne necessarie (`ReadSchema: struct<user_id, business_id, stars>` per `review`, `<user_id, elite>` per `user`): Catalyst applica il *column pruning* da solo. Il `select` esplicito è utile per la leggibilità del codice, ma non ha un effetto misurabile sui tempi. Va ricordato inoltre che, per un CSV, le colonne scartate vengono comunque lette dal disco (i byte letti restano gli stessi: circa 6,3 GiB per `review`) perché il formato è testuale e a righe.
- **Il riuso del partizionamento su `user_id` non avviene.** `review` viene ridistribuita su `user_id` due volte (una per il conteggio, una per il join con gli utenti): nel piano non c'è nessuna riduzione di scambi dovuta a questo.
- **Il costo della lettura di `review.csv` resta.** Entrambe le versioni la leggono due volte. Una versione che la leggesse una sola volta (per esempio, scrivendo prima un formato colonnare come Parquet) potrebbe ridurre ancora le scansioni, ma sposterebbe il costo in una fase di conversione.
- **Una sola esecuzione per configurazione.** I tempi sono misure singole, sul cluster di AWS Academy: vanno letti come ordini di grandezza e non come valori precisi.
- **Risorse piccole e core sovrassegnati.** Con nodi `m4.large` e più core dichiarati che vCPU disponibili (4 su 2 nella A, 6 su 4 nella B), il confronto tra configurazioni è indicativo.

## 6. Risultati dell'analisi

Il job risponde alla domanda di partenza (come si comportano le fasce di utenti nelle diverse aree geografiche); i dettagli e i grafici sono in `visualizzazione_risultati.ipynb`. In sintesi:

- gli utenti **elite** assegnano in media circa 3,97 stelle contro 3,68 dei non elite, in tutti gli stati e in tutte le fasce;
- il gruppo più numeroso (circa 40% delle recensioni) è quello dei *non elite occasionali*, ed è anche quello con la media più bassa;
- il tipo di utente conta più dell'area geografica: la quota di power user di una città non è correlata con la media delle stelle.

Due note sui dati: l'output contiene alcune chiavi duplicate (122), che sono probabilmente dovute a città con spazi iniziali o finali nel file `business.csv` (il writer CSV di Spark li rimuove in scrittura) e che il notebook riunisce con una media pesata; e, a causa dell'arricchimento, i volumi assoluti sono multipli di 10 e non vanno letti come numeri reali.

## 7. Conclusioni

- Le due versioni producono **lo stesso risultato** e la versione ottimizzata è circa **il 42% più veloce** sul dataset completo, in entrambe le configurazioni testate.
- Il guadagno principale (circa tre quarti) viene dallo **schema esplicito**, che elimina le letture di inferenza; il resto da **broadcast join + AQE**, che accorciano la coda del job (-38%) e riducono lo shuffle del 23%.
- Il **select anticipato** non ha un effetto misurabile perché Spark lo fa già da solo, e la **cache** si è rivelata controproducente (+140 s) perché i dati non entrano in memoria: entrambe sono state verificate sulle history e non vengono presentate come ottimizzazioni riuscite.
- L'**aggiunta di executor** accelera ogni versione di circa 1,8x, in modo indipendente dalle ottimizzazioni.
- Le ottimizzazioni più efficaci riguardano la **lettura dei dati** più che la struttura del piano: il costo dominante resta leggere circa 7 GiB di CSV da S3, che le due versioni pagano entrambe due volte.
