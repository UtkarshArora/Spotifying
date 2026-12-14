# Spotifying: 60 years of music trends with Hadoop

A big data analysis of what people listen to and how music itself has changed, built by cleaning and joining several large public music datasets with Hadoop MapReduce.

## Datasets

| Dataset | What it adds |
| :-- | :-- |
| Spotify tracks | Audio features per song (energy, danceability, valence, acousticness, loudness, tempo and more) and release year |
| Billboard Hot 100 | Weekly chart rank, peak position and weeks on the chart |
| #nowplaying tweets (MMTD) | What people actually said they were listening to, by user, artist and track |
| Top 10,000 artists | Artist-level metadata |

## Pipeline

1. **Clean** each dataset with a MapReduce job. Mappers parse quoted CSV safely, drop malformed rows, fill or flag missing values, and track every fix with Hadoop counters. (`SpotifyCleanMapper.java`, `SpotifyCleanDriver.java`, `hot100Mapper.java`, `tweets_clean_mapper.py`, `tweets_clean_reducer.py`)
2. **Profile** the tweet data with a Hadoop Streaming job in Python that counts tweets per user, artist and track. (`tweet_profile_mapper.py`, `tweet_profile_reducer.py`)
3. **Aggregate audio features over time,** averaging each feature by decade. (`AudioFeaturesByYear.java`)
4. **Join** the cleaned datasets on normalized artist and track names. (`merge_mmtd.py`, `merge_spotify_top.py`)
5. **Analyze,** for example the most-tweeted tracks and how tweet volume relates to Spotify popularity. (`mmtd_insights.py`)

## Run it

The Java jobs run on a Hadoop cluster. Example for the Spotify cleaning job:

```bash
javac -classpath "$(hadoop classpath)" -d build SpotifyCleanMapper.java SpotifyCleanDriver.java
jar -cvf spotifyclean.jar -C build/ .
hadoop jar spotifyclean.jar SpotifyCleanDriver <input path> <output path>
```

The Python streaming job:

```bash
hadoop jar $HADOOP_STREAMING_JAR \
  -files tweet_profile_mapper.py,tweet_profile_reducer.py \
  -mapper tweet_profile_mapper.py -reducer tweet_profile_reducer.py \
  -input <tweets path> -output <output path>
```

The merge and analysis scripts run locally with pandas on the cleaned output.

## Notes

Built for a big data course at NYU. The raw datasets are not included because of their size.
