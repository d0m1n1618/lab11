# Laboratorium 11 - Spark Structured Streaming

## Cel laboratorium

Celem ćwiczenia było praktyczne poznanie przetwarzania strumieniowego danych w Apache Spark Structured Streaming. W projekcie utworzono strumieniowy DataFrame, wykonano transformacje i agregacje na danych napływających w czasie, wykorzystano okna czasowe, watermarking, checkpointing oraz zapis wyników do konsoli i plików.

- Zadanie 1: uruchomiono lokalną sesję Spark i wypisano wersję Spark.
- Zadanie 2: utworzono źródło streamingowe oparte na plikach CSV, zdefiniowano schemat danych i sprawdzono `df.isStreaming`.
- Zadanie 3: wykonano transformacje, filtrowanie, dodanie kolumny oraz agregację według kategorii.
- Zadanie 4: wykonano agregacje w oknach czasowych, zastosowano watermarking i porównano okna stałe z przesuwającymi.
- Zadanie 5: zapisano wyniki do Parquet, skonfigurowano checkpointing i wczytano zapisane wyniki jako zwykły DataFrame batch.

## Wymagania

Do uruchomienia projektu wykorzystano:

- Python 3.11,
- Java JDK,
- Apache Spark 4.1.1,
- PySpark,
- pandas,
- pyarrow,
- psutil.

Instalacja zależności:

```cmd
pip install -r requirements.txt
```

## Konfiguracja środowiska

Projekt był uruchamiany lokalnie na Windowsie w środowisku wirtualnym `.venv`.

Konfiguracja w CMD:

```cmd
set SPARK_HOME=C:\spark-4.1.1-bin-hadoop3
set PATH=%SPARK_HOME%\bin;%PATH%
set PYSPARK_PYTHON=%CD%\.venv\Scripts\python.exe
set PYSPARK_DRIVER_PYTHON=%CD%\.venv\Scripts\python.exe
```

Dodatkowo, ze względu na pracę Sparka na Windowsie, skonfigurowano pliki Hadoop/Winutils:

```cmd
set HADOOP_HOME=C:\hadoop
set PATH=%HADOOP_HOME%\bin;%PATH%
```

## Uruchomienie projektu

Aplikacja składa się z trzech skryptów.

### 1. Generator danych

Generator tworzy kolejne pliki CSV w folderze `data/input_stream`.

```cmd
python src\01_generate_stream_data.py
```

Generator dodaje nowe pliki co kilka sekund. Każdy plik zawiera dane w formacie:

```csv
event_time,user_id,category,amount,status
2026-05-01 10:00:00,u001,books,39.99,paid
```

### 2. Aplikacja streamingowa

W drugim terminalu uruchamiana jest właściwa aplikacja Spark Structured Streaming:

```cmd
python src\02_structured_streaming_lab.py
```

Aplikacja czyta strumieniowo nowe pliki CSV z katalogu wejściowego, wykonuje transformacje, agregacje, okna czasowe, watermarking oraz zapis wyników do konsoli i plików Parquet.

### 3. Odczyt wyników zapisanych przez streaming

Po zakończeniu działania streamingu zapisane wyniki można wczytać jako zwykły DataFrame batch:

```cmd
python src\03_read_stream_results.py
```

## Zadanie 1 - przygotowanie środowiska

Utworzono aplikację PySpark uruchamiającą lokalną sesję Spark:

```python
spark = SparkSession.builder \
    .appName("LAB11_StructuredStreaming") \
    .master("local[1]") \
    .getOrCreate()
```

W aplikacji wypisywana jest wersja Spark:

```python
print("Spark version:", spark.version)
```

Podczas uruchomienia potwierdzono działanie środowiska Spark. W konsoli pojawiła się wersja:

```text
Spark version: 4.1.1
```

## Zadanie 2 - strumieniowe wczytywanie danych

Źródłem danych strumieniowych jest folder:

```text
data/input_stream
```

Do tego folderu generator automatycznie dodaje kolejne pliki CSV. Dane zawierają wymagane pola:

- `event_time` - czas zdarzenia,
- `user_id` - identyfikator użytkownika,
- `category` - kategoria zdarzenia,
- `amount` - wartość liczbowa,
- `status` - status zdarzenia.

W aplikacji zdefiniowano jawny schemat danych:

```python
schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True),
])
```

Dane są wczytywane za pomocą `readStream`:

```python
df = spark.readStream \
    .schema(schema) \
    .option("header", True) \
    .csv("data/input_stream")
```

Sprawdzono również, czy DataFrame jest strumieniowy:

```python
print("Czy DataFrame jest strumieniowy:", df.isStreaming)
```

## Zadanie 3 - transformacje i agregacje strumieniowe

Na danych wykonano kilka transformacji:

- konwersję `event_time` do typu timestamp,
- usunięcie rekordów z pustym lub niepoprawnym czasem,
- usunięcie rekordów bez wartości `amount`,
- filtrowanie rekordów o dodatniej wartości `amount`,
- wybór najważniejszych kolumn,
- filtrowanie zdarzeń o statusie `paid`,
- dodanie kolumny `amount_with_fee`.

Fragment kodu:

```python
cleaned_df = df \
    .withColumn("event_time", to_timestamp(col("event_time"))) \
    .filter(col("event_time").isNotNull()) \
    .filter(col("amount").isNotNull()) \
    .filter(col("amount") > 0) \
    .select("event_time", "user_id", "category", "amount", "status")

paid_events = cleaned_df \
    .filter(col("status") == "paid") \
    .withColumn("amount_with_fee", round(col("amount") * 1.05, 2))
```

Następnie przygotowano agregację według kategorii:

```python
category_summary = paid_events \
    .groupBy("category") \
    .agg(
        count("*").alias("events_count"),
        round(spark_sum("amount"), 2).alias("total_amount"),
        round(spark_sum("amount_with_fee"), 2).alias("total_amount_with_fee")
    )
```

Wynik został zapisany do konsoli w trybie `complete`:

```python
console_query = category_summary.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .queryName("category_summary_console") \
    .start()
```

## Zadanie 4 - okna czasowe i watermarking

Aplikacja została rozbudowana o agregacje w oknach czasowych.

### Okna stałe

Zastosowano okna 10-minutowe:

```python
window_summary = paid_events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes"),
        col("category")
    ) \
    .agg(
        count("*").alias("events_count"),
        round(spark_sum("amount"), 2).alias("total_amount")
    )
```

### Okna przesuwające

Dodatkowo zastosowano okna przesuwające: długość okna 10 minut, przesunięcie co 5 minut.

```python
sliding_window_summary = paid_events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes", "5 minutes"),
        col("category")
    ) \
    .agg(
        count("*").alias("events_count"),
        round(spark_sum("amount"), 2).alias("total_amount")
    )
```

Okna stałe dzielą czas na niepokrywające się przedziały. Okna przesuwające mogą się nakładać, dlatego jedno zdarzenie może zostać uwzględnione w więcej niż jednym oknie.

### Watermarking

Watermark ustawiono na 10 minut:

```python
withWatermark("event_time", "10 minutes")
```

Watermark określa, jak długo Spark czeka na dane opóźnione. Dane mieszczące się w limicie mogą zostać uwzględnione w agregacjach, natomiast dane zbyt mocno opóźnione mogą zostać pominięte po zamknięciu okna.

Generator danych tworzy również dane opóźnione. Co kilka batchy generowane są zdarzenia z czasem wcześniejszym niż aktualny:

```python
late = batch_id % 5 == 0
```

## Zadanie 5 - zapis wyników i checkpointing

Wynik agregacji okienkowej został zapisany do plików Parquet:

```python
file_query = window_summary.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "data/output_stream/window_summary") \
    .option("checkpointLocation", "checkpoints/window_summary") \
    .queryName("window_summary_file") \
    .start()
```

Checkpointing skonfigurowano w folderze:

```text
checkpoints/window_summary
```

Dzięki checkpointingowi Spark zapamiętuje postęp przetwarzania, informacje o przetworzonych plikach oraz stan agregacji. Po zatrzymaniu i ponownym uruchomieniu aplikacji możliwe jest kontynuowanie pracy bez ponownego przetwarzania tych samych danych wejściowych.

Po zakończeniu działania aplikacji zapisane wyniki zostały odczytane jako zwykły DataFrame batch:

```python
df = spark.read.parquet("data/output_stream/window_summary")
df.show(50, truncate=False)
```

### Generator danych

Generator automatycznie dodawał kolejne pliki CSV do folderu wejściowego `data/input_stream`.

![Generator danych](screenshots/01_generator_files.png)

### Uruchomiona aplikacja streamingowa

Aplikacja Spark Structured Streaming została uruchomiona lokalnie i zaczęła przetwarzać dane wejściowe.

![Uruchomiona aplikacja streamingowa](screenshots/02_streaming_started.png)

### Wyniki w konsoli streamingu

W konsoli widoczne były kolejne mikrobatche, agregacje po kategoriach oraz agregacje w oknach czasowych.

![Wyniki streamingu](screenshots/03_streaming_batches.png)

### Odczyt wyników zapisanych do Parquet

Po zatrzymaniu aplikacji wynik zapisany przez streaming został odczytany jako zwykły DataFrame batch.

![Odczyt wyników batch](screenshots/04_batch_read_results.png)

## Analiza wyników

Podczas działania aplikacji Spark Structured Streaming poprawnie przetwarzał kolejne pliki CSV dodawane do folderu `data/input_stream`. W konsoli widoczne były kolejne mikrobatche, m.in. `Batch: 0`, `Batch: 1` oraz `Batch: 2`. Oznacza to, że dane nie zostały przetworzone jednorazowo, lecz były obsługiwane stopniowo wraz z pojawianiem się nowych plików.

Wyniki agregacji według kategorii pokazały liczbę zdarzeń, sumę wartości `amount` oraz sumę wartości po dodaniu dodatkowej opłaty `amount_with_fee`. Dla przykładowego batcha widoczne były kategorie `books`, `electronics`, `sports`, `clothing` oraz `home`. Wraz z dopływem kolejnych plików wartości `events_count` i `total_amount` rosły, co potwierdza działanie strumieniowego przetwarzania danych.

Aplikacja poprawnie wykonała również agregacje okienkowe. Wyniki zawierały przedziały czasowe, kategorię, liczbę zdarzeń oraz łączną wartość w danym oknie. Widoczne były okna przesunięte względem siebie, np. `00:00-00:10`, `00:05-00:15` i `00:10-00:20`, co potwierdza działanie okien przesuwających.

Po zatrzymaniu aplikacji streamingowej uruchomiono skrypt `03_read_stream_results.py`, który wczytał zapisane wyniki z folderu `data/output_stream/window_summary` jako zwykły DataFrame batch. Wyniki nie były puste, co potwierdza, że zapis strumienia do plików Parquet działa poprawnie.

Odczytane dane zawierały kolumny `window`, `category`, `events_count` oraz `total_amount`. Przykładowe wyniki pokazały zagregowane wartości dla kategorii `electronics`, `clothing`, `sports`, `books` oraz `home` w konkretnych oknach czasowych. Potwierdza to poprawne działanie zapisu wyników, agregacji okienkowej oraz późniejszego odczytu batchowego.

## Czas zdarzenia a czas przetwarzania

Czas zdarzenia to czas zapisany w danych, np. moment wykonania transakcji lub wystąpienia zdarzenia. Tutaj jest to kolumna `event_time`.

Czas przetwarzania to moment, w którym Spark faktycznie odczytuje i przetwarza rekord. Dane mogą dotrzeć z opóźnieniem, dlatego w streamingu często ważniejszy jest czas zdarzenia niż czas przetwarzania.

## Batch a streaming

Przetwarzanie batch działa na skończonym zbiorze danych. Program wczytuje dane, wykonuje obliczenia i kończy pracę.

Przetwarzanie streaming działa ciągle. Program czeka na nowe dane i przetwarza je w kolejnych mikrobatchach bez restartowania aplikacji.

## Tryby outputMode

`append` dopisuje tylko nowe, finalne wiersze do wyniku. W przypadku agregacji okienkowej z watermarkiem oznacza to, że wynik zostanie zapisany dopiero po zamknięciu okna.

`update` wypisuje tylko te wiersze, które zmieniły się od ostatniego triggera. Ten tryb dobrze sprawdza się przy podglądzie aktualizowanych agregacji w konsoli.

`complete` wypisuje cały aktualny wynik agregacji po każdym triggerze. W laboratorium użyto go do agregacji według kategorii.

## Checkpointing a zwykły zapis wyników

Zwykły zapis wyników przechowuje dane wyjściowe, np. pliki Parquet z wynikami agregacji.

Checkpointing przechowuje metadane działania streamingu, informacje o przetworzonych plikach oraz stan operacji stanowych. Dzięki temu po restarcie aplikacji Spark może kontynuować pracę bez rozpoczynania przetwarzania od początku.

## Podsumowanie

W laboratorium wykonano kompletną aplikację Spark Structured Streaming. Dane były generowane automatycznie jako kolejne pliki CSV, a Spark przetwarzał je bez restartowania programu. W projekcie wykonano transformacje, agregacje, okna czasowe, watermarking, checkpointing, zapis wyników do konsoli oraz zapis i późniejszy odczyt wyników z plików Parquet. Cel laboratorium został spełniony.
