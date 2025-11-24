#!/usr/bin/env python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, row_number, abs as spark_abs
from pyspark.sql.window import Window
import xml.etree.ElementTree as ET
import re
import sys
import os
import json


def parse_wikipedia_page(xml_text):
    """
    Parse a single Wikipedia page XML and extract film information.
    Returns a dictionary with film data or None if not a film page.
    """
    try:
        # Parse the XML
        root = ET.fromstring(xml_text)
        
        # Extract title and text
        title_elem = root.find('title')
        text_elem = root.find('revision/text')
        
        if title_elem is None or text_elem is None or text_elem.text is None:
            return None
        
        title = title_elem.text
        text = text_elem.text
        
        # Quick check if it's a film page
        if not is_film_page(text):
            return None
        
        # Extract film data
        film_data = extract_film_data(title, text)
        
        if film_data:
            return film_data
        
        return None
        
    except Exception as e:
        return None


def is_film_page(text):
    """Check if page contains film infobox"""
    if not text:
        return False
    # Check first 2000 characters for film infobox
    start = text[:2000].lower()
    return '{{infobox film' in start


def extract_film_data(title, text):
    """Extract structured film data from Wikipedia page text"""
    try:
        # Extract infobox
        infobox = extract_infobox(text)
        if not infobox:
            return None
        
        # Extract fields
        film_data = {
            'title': title,
            'wikipedia_title': title,
            'name': extract_field(infobox, 'name') or title,
            'director': extract_field(infobox, 'director'),
            'producer': extract_field(infobox, 'producer'),
            'writer': extract_writer(infobox),
            'starring': extract_list_field(infobox, 'starring'),
            'release_date': extract_field(infobox, 'released'),
            'year': extract_year(infobox, text),
            'runtime': extract_runtime(infobox),
            'country': extract_field(infobox, 'country'),
            'language': extract_field(infobox, 'language'),
            'budget': extract_field(infobox, 'budget'),
            'cinematography': extract_field(infobox, 'cinematography'),
            'music': extract_field(infobox, 'music'),
            'distributor': extract_field(infobox, 'distributor'),
            'based_on': extract_based_on(infobox),
            'plot': extract_plot(text),
            'categories': extract_categories(text)
        }
        
        return film_data
        
    except Exception as e:
        return None


def extract_infobox(text):
    """Extract infobox using bracket counting for nested templates"""
    infobox_start = re.search(r'{{[Ii]nfobox [Ff]ilm', text, re.IGNORECASE)
    if not infobox_start:
        return None
    
    start_pos = infobox_start.start()
    bracket_count = 0
    i = start_pos
    
    while i < len(text):
        if text[i:i+2] == '{{':
            bracket_count += 1
            i += 2
        elif text[i:i+2] == '}}':
            bracket_count -= 1
            i += 2
            if bracket_count == 0:
                return text[start_pos:i]
        else:
            i += 1
    
    return None


def extract_field(infobox, field_name):
    """Extract a single field from infobox"""
    pattern = r'\|\s*' + re.escape(field_name) + r'\s*=\s*(.+?)(?=\n\s*\||}}$)'
    match = re.search(pattern, infobox, re.IGNORECASE | re.DOTALL)
    if match:
        value = clean_wiki_text(match.group(1).strip())
        return value if value else None
    return None


def extract_list_field(infobox, field_name):
    """Extract a list field (e.g., starring) from infobox"""
    pattern = r'\|\s*' + re.escape(field_name) + r'\s*=\s*(.+?)(?=\n\s*\||}}$)'
    match = re.search(pattern, infobox, re.IGNORECASE | re.DOTALL)
    if not match:
        return []
    
    field_value = match.group(1).strip()
    
    # Extract linked names: [[Name]] or [[Name|Display]]
    linked = re.findall(r'\[\[([^\]|]+?)(?:\|[^\]]+)?\]\]', field_value)
    if linked:
        return [name.strip() for name in linked if name.strip()][:10]
    
    # Fallback: split by separators
    items = re.split(r'[,\n]|\*\s*', clean_wiki_text(field_value))
    return [item.strip() for item in items if item.strip()][:10]


def extract_writer(infobox):
    """Extract writer/screenplay from infobox"""
    return extract_field(infobox, 'writer') or extract_field(infobox, 'screenplay')


def extract_runtime(infobox):
    """Extract runtime in minutes from infobox"""
    runtime_field = extract_field(infobox, 'runtime')
    if runtime_field:
        match = re.search(r'(\d+)', runtime_field)
        return match.group(1) if match else None
    return None


def extract_based_on(infobox):
    """Extract 'based on' information from infobox"""
    pattern = r'\|\s*based[_ ]on\s*=\s*(.+?)(?=\n\s*\||}}$)'
    match = re.search(pattern, infobox, re.IGNORECASE | re.DOTALL)
    if not match:
        return None
    
    field_value = match.group(1).strip()
    based_match = re.search(r'{{based on\s*\|\s*([^}|]+)', field_value, re.IGNORECASE)
    return clean_wiki_text(based_match.group(1) if based_match else field_value)


def extract_categories(text):
    """Extract categories from page text"""
    categories = re.findall(r'\[\[Category:([^\]]+)\]\]', text, re.IGNORECASE)
    if categories:
        return [clean_wiki_text(cat) for cat in categories[:15]]
    return []


def extract_year(infobox, text):
    """Extract release year"""
    # First try from release_date field
    release_date = extract_field(infobox, 'released')
    if release_date:
        # Look for {{Film date|year|month|day}} pattern BEFORE cleaning
        date_match = re.search(r'{{[Ff]ilm date[^}]*?\|(?:df=[^|]+\|)?(\d{4})', release_date)
        if date_match:
            return int(date_match.group(1))
        
        # Look for any 4-digit year
        year_match = re.search(r'\b(19\d{2}|20\d{2})\b', release_date)
        if year_match:
            return int(year_match.group(1))
    
    # Fallback: search in title or beginning of text
    title_year = re.search(r'\b(19\d{2}|20\d{2})\b', text[:500])
    if title_year:
        return int(title_year.group(1))
    
    return None


def extract_plot(text):
    """Extract plot/summary from page text"""
    # Look for Plot or Synopsis section
    plot_match = re.search(r'==\s*(?:Plot|Synopsis)\s*==\s*\n(.+?)(?=\n==|\Z)', text, re.IGNORECASE | re.DOTALL)
    if plot_match:
        plot = plot_match.group(1).strip()
        # Clean plot text
        plot = re.sub(r'\[\[[^\]]+\]\]', '', plot)  # Remove links
        plot = re.sub(r"'{2,}", '', plot)  # Remove bold/italic
        plot = re.sub(r'<[^>]+>', '', plot)  # Remove HTML
        plot = re.sub(r'{{[^}]+}}', '', plot)  # Remove templates
        plot = re.sub(r'\n+', ' ', plot)  # Replace newlines
        plot = re.sub(r'\s+', ' ', plot)  # Normalize spaces
        plot = plot.strip()
        # Take first 500 characters
        return plot[:500] if plot else None
    
    return None


def clean_wiki_text(text):
    """Remove Wikipedia markup from text"""
    if not text:
        return ""
    
    # Remove references
    text = re.sub(r'<ref[^>]*>.*?</ref>', '', text, flags=re.DOTALL)
    text = re.sub(r'<ref[^>]*\/>', '', text)
    
    # Remove comments
    text = re.sub(r'<!--.*?-->', '', text, flags=re.DOTALL)
    
    # Remove HTML tags
    text = re.sub(r'<[^>]+>', '', text)
    
    # Remove file/image links
    text = re.sub(r'\[\[File:.*?\]\]', '', text, flags=re.IGNORECASE | re.DOTALL)
    text = re.sub(r'\[\[Image:.*?\]\]', '', text, flags=re.IGNORECASE | re.DOTALL)
    
    # Handle common templates by extracting useful content BEFORE removing links
    # {{Plainlist|content}} -> content
    text = re.sub(r'{{[Pp]lainlist\s*\|\s*(.*?)}}', r'\1', text, flags=re.DOTALL)
    # {{Flatlist|content}} -> content
    text = re.sub(r'{{[Ff]latlist\s*\|\s*(.*?)}}', r'\1', text, flags=re.DOTALL)
    # {{Unbulleted list|content}} -> content
    text = re.sub(r'{{[Uu]nbulleted list\s*\|\s*(.*?)}}', r'\1', text, flags=re.DOTALL)
    # {{ubl|item1|item2}} -> item1, item2
    ubl_match = re.search(r'{{ubl\s*\|([^}]+)}}', text, re.IGNORECASE)
    if ubl_match:
        items = ubl_match.group(1).split('|')
        text = re.sub(r'{{ubl[^}]*}}', ', '.join(items), text, flags=re.IGNORECASE)
    
    # {{Film date|year|month|day}} -> extract date parts
    date_match = re.search(r'{{[Ff]ilm date[^}]*?\|(?:df=[^|]+\|)?(\d{4})\|(\d{1,2})\|(\d{1,2})', text)
    if date_match:
        year, month, day = date_match.groups()
        text = re.sub(r'{{[Ff]ilm date[^}]*}}', f'{year}-{month.zfill(2)}-{day.zfill(2)}', text)
    
    # {{based on|title|author}} -> remove it
    text = re.sub(r'{{[Bb]ased on[^}]*}}', '', text)
    
    # Remove remaining templates (generic cleanup)
    text = re.sub(r'{{[^}]*}}', '', text)
    
    # Remove wiki links but keep text: [[Link|Text]] -> Text, [[Link]] -> Link
    text = re.sub(r'\[\[(?:[^|\]]*\|)?([^\]]+)\]\]', r'\1', text)
    
    # Remove bold and italic
    text = re.sub(r"'{2,}", '', text)
    
    # Remove bullet points and list markers
    text = re.sub(r'^\s*[\*#]+\s*', '', text, flags=re.MULTILINE)
    
    # Clean up whitespace
    text = re.sub(r'\s+', ' ', text)
    
    return text.strip()


def split_xml_pages(file_path):
    """
    Generator that reads a Wikipedia XML dump and yields individual page XML strings.
    Works with both compressed (.bz2) and uncompressed files.
    """
    import bz2
    
    # Determine if file is compressed
    is_compressed = file_path.endswith('.bz2')
    
    if is_compressed:
        file_obj = bz2.open(file_path, 'rt', encoding='utf-8')
    else:
        file_obj = open(file_path, 'r', encoding='utf-8')
    
    page_buffer = []
    in_page = False
    
    try:
        for line in file_obj:
            if '<page>' in line:
                in_page = True
                page_buffer = [line]
            elif '</page>' in line:
                page_buffer.append(line)
                # Yield complete page
                yield ''.join(page_buffer)
                page_buffer = []
                in_page = False
            elif in_page:
                page_buffer.append(line)
    finally:
        file_obj.close()


def process_wikipedia_dump_spark(spark, dump_path, output_path):
    """Process Wikipedia XML dump using PySpark with distributed parallel reading"""
    import time
    import os
    start_time = time.time()
    
    print(f"\n{'='*80}")
    print(f"WIKIPEDIA FILM EXTRACTION")
    print(f"{'='*80}")
    print(f"Input:  {dump_path}")
    print(f"Output: {output_path}")
    print(f"{'='*80}\n")
    
    # Check file size
    file_size_gb = os.path.getsize(dump_path) / (1024**3)
    print(f"File size: {file_size_gb:.1f} GB\n")
    
    # Read file with Spark's distributed text reader
    print("[1/3] Reading dump with Spark (fully parallel)...")
    
    # Spark can read plain text files in parallel by splitting at newlines
    # For XML, we read all lines then group into pages
    lines_rdd = spark.sparkContext.textFile(dump_path, minPartitions=spark.sparkContext.defaultParallelism * 4)
    
    print(f"  Partitions: {lines_rdd.getNumPartitions()}")
    
    # Group lines into complete page XMLs using mapPartitions for efficiency
    def extract_pages_from_partition(lines_iter):
        """Extract complete <page>...</page> blocks from partition"""
        page_buffer = []
        in_page = False
        
        for line in lines_iter:
            if '<page>' in line:
                in_page = True
                page_buffer = [line]
            elif '</page>' in line:
                page_buffer.append(line)
                yield '\n'.join(page_buffer)
                page_buffer = []
                in_page = False
            elif in_page:
                page_buffer.append(line)
    
    print("[2/3] Extracting film data (distributed across all cores)...")
    
    # Extract pages and parse in parallel
    pages_rdd = lines_rdd.mapPartitions(extract_pages_from_partition)
    films_rdd = pages_rdd.map(parse_wikipedia_page).filter(lambda x: x is not None)
    
    # Collect results
    films = films_rdd.collect()
    
    print(f"  Extracted: {len(films):,} films\n")
    
    # Save results
    print("[3/3] Saving to JSON...")
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(films, f, indent=2, ensure_ascii=False)
    
    total_time = time.time() - start_time
    print(f"\n{'='*80}")
    print(f"SUCCESS: {len(films):,} films saved to {output_path}")
    print(f"Total time: {total_time/60:.1f} minutes ({file_size_gb*60/total_time:.1f} GB/min)")
    print(f"{'='*80}\n")
    
    return films


def normalize_title_for_matching(title):
    """
    Normalize title for fuzzy matching.
    Removes articles (the, a, an), year, and punctuation.
    """
    if not title:
        return ''
    
    # Convert to lowercase
    title = title.lower()
    # Remove year in parentheses
    title = re.sub(r'\(\d{4}\)', '', title)
    # Remove leading articles
    title = re.sub(r'^(the|a|an)\s+', '', title)
    # Remove all non-alphanumeric except spaces
    title = re.sub(r'[^\w\s]', '', title)
    # Remove extra spaces
    title = re.sub(r'\s+', ' ', title).strip()
    return title


def merge_film_data_spark(spark, wiki_films_path, existing_films_path, output_path):
    """Merge Wikipedia film data with existing film data using PySpark"""
    import time
    start_time = time.time()
    
    print(f"\n{'='*80}")
    print(f"MERGING FILMS")
    print(f"{'='*80}")
    print(f"Wikipedia: {wiki_films_path}")
    print(f"Existing:  {existing_films_path}")
    print(f"Output:    {output_path}")
    print(f"{'='*80}\n")
    
    # Load data
    print("[1/4] Loading data...")
    with open(wiki_films_path, 'r', encoding='utf-8') as f:
        wiki_films = json.load(f)
    with open(existing_films_path, 'r', encoding='utf-8') as f:
        existing_data = json.load(f)
    print(f"  Wikipedia films: {len(wiki_films):,}")
    print(f"  Existing films:  {len(existing_data):,}\n")
    
    # Normalize titles
    print("[2/4] Normalizing titles for matching...")
    for film in wiki_films:
        film['title_norm'] = normalize_title_for_matching(film.get('title', ''))
        film['year_str'] = str(film.get('year', '')) if film.get('year') else ''
    
    existing_list = []
    for film_id, film_data in existing_data.items():
        title = film_data.get('title', '')
        if title:
            year_match = re.search(r'\((\d{4})\)', title)
            existing_list.append({
                'original_id': film_id,
                'title': title,
                'title_norm': normalize_title_for_matching(title),
                'year_str': year_match.group(1) if year_match else ''
            })
    print(f"  Normalized {len(existing_list):,} existing titles\n")
    
    # Create DataFrames and join
    print("[3/4] Performing distributed join...")
    wiki_df = spark.createDataFrame(wiki_films)
    existing_df = spark.createDataFrame(existing_list)
    
    # Join on normalized titles (this creates duplicates if multiple films have same normalized title)
    joined_df = existing_df.alias('ex').join(
        wiki_df.alias('wiki'),
        col('ex.title_norm') == col('wiki.title_norm'),
        'inner'
    )
    
    # Deduplicate: keep only best match per Wikipedia film (by year proximity)
    # Convert empty strings to null before casting to int
    from pyspark.sql.functions import when
    
    window = Window.partitionBy('wiki.title').orderBy(
        spark_abs(
            when(col('ex.year_str') == '', lit(0)).otherwise(col('ex.year_str').cast('int')) - 
            when(col('wiki.year_str') == '', lit(0)).otherwise(col('wiki.year_str').cast('int'))
        )
    )
    
    best_matches_df = joined_df.withColumn('rank', row_number().over(window)) \
        .filter(col('rank') == 1) \
        .drop('rank') \
        .select(
            col('ex.original_id').alias('matched_film_id'),
            col('wiki.title').alias('wiki_title'),
            col('wiki.title_norm').alias('wiki_title_norm'),
            col('wiki.wikipedia_title').alias('wiki_wikipedia_title'),
            col('wiki.director').alias('wiki_director'),
            col('wiki.producer').alias('wiki_producer'),
            col('wiki.writer').alias('wiki_writer'),
            col('wiki.starring').alias('wiki_starring'),
            col('wiki.release_date').alias('wiki_release_date'),
            col('wiki.year').alias('wiki_year'),
            col('wiki.runtime').alias('wiki_runtime'),
            col('wiki.country').alias('wiki_country'),
            col('wiki.language').alias('wiki_language'),
            col('wiki.budget').alias('wiki_budget'),
            col('wiki.cinematography').alias('wiki_cinematography'),
            col('wiki.music').alias('wiki_music'),
            col('wiki.distributor').alias('wiki_distributor'),
            col('wiki.based_on').alias('wiki_based_on'),
            col('wiki.plot').alias('wiki_plot'),
            col('wiki.categories').alias('wiki_categories')
        )
    
    # Left outer join all existing films with best matches
    matched_df = existing_df.alias('ex').join(
        best_matches_df,
        col('ex.original_id') == col('matched_film_id'),
        'left_outer'
    ).select(
        col('ex.original_id').alias('film_id'),
        col('ex.title').alias('existing_title'),
        col('ex.title_norm').alias('existing_title_norm'),
        col('wiki_title'),
        col('wiki_title_norm'),
        col('wiki_wikipedia_title'),
        col('wiki_director'),
        col('wiki_producer'),
        col('wiki_writer'),
        col('wiki_starring'),
        col('wiki_release_date'),
        col('wiki_year'),
        col('wiki_runtime'),
        col('wiki_country'),
        col('wiki_language'),
        col('wiki_budget'),
        col('wiki_cinematography'),
        col('wiki_music'),
        col('wiki_distributor'),
        col('wiki_based_on'),
        col('wiki_plot'),
        col('wiki_categories')
    )
    
    matched_data = matched_df.collect()
    print(f"  Join complete\n")
    
    # Merge logic
    print("[4/4] Merging Wikipedia data into films...")
    
    # Track statistics
    matched_count = 0
    updated_count = 0
    matched_wiki_titles = set()
    merged_films = {}
    
    # Field mapping - Wikipedia field -> existing field names
    field_mapping = {
        'director': ['director', 'directors'],
        'producer': ['producer', 'producers'],
        'writer': ['writer', 'writers', 'screenplay'],
        'starring': ['starring', 'cast', 'actors'],
        'release_date': ['release_date', 'release', 'released'],
        'year': ['year', 'release_year'],
        'runtime': ['runtime', 'duration'],
        'country': ['country', 'countries'],
        'language': ['language', 'languages'],
        'budget': ['budget'],
        'cinematography': ['cinematography', 'cinematographer'],
        'music': ['music', 'composer'],
        'distributor': ['distributor'],
        'based_on': ['based_on'],
        'plot': ['plot', 'overview', 'synopsis', 'description'],
        'categories': ['categories', 'tags']
    }
    
    # Process each existing film
    for row in matched_data:
        row_dict = row.asDict()
        film_id = row_dict.get('film_id')
        
        # Get original film data from existing_data
        original_film = existing_data.get(film_id, {})
        merged_film = dict(original_film)
        
        # Check if we have a Wikipedia match (wiki_title will be None if no match)
        wiki_title = row_dict.get('wiki_title')
        if wiki_title:  # Has match
            matched_count += 1
            wiki_title_norm = row_dict.get('wiki_title_norm')
            if wiki_title_norm:
                matched_wiki_titles.add(wiki_title_norm)
            has_updates = False
            
            # Merge Wikipedia data - only add if field is missing or empty
            for wiki_field, existing_field_names in field_mapping.items():
                wiki_value = row_dict.get(f'wiki_{wiki_field}')
                
                # Skip if Wikipedia value is None or empty
                if wiki_value is None or wiki_value == '' or wiki_value == []:
                    continue
                
                # Check if any existing field has a value
                field_has_value = False
                for field_name in existing_field_names:
                    existing_value = merged_film.get(field_name)
                    if existing_value is not None and existing_value != '' and existing_value != []:
                        field_has_value = True
                        break
                
                # If no existing value, add Wikipedia data using the first field name from the mapping
                if not field_has_value:
                    # Use the first field name as the target field
                    target_field = existing_field_names[0]
                    merged_film[target_field] = wiki_value
                    has_updates = True
            
            # Always add Wikipedia source metadata if matched
            wiki_wikipedia_title = row_dict.get('wiki_wikipedia_title')
            if wiki_wikipedia_title:
                merged_film['wikipedia_source'] = wiki_wikipedia_title
                has_updates = True
            
            if has_updates:
                updated_count += 1
        
        merged_films[film_id] = merged_film
    
    # Add new Wikipedia films
    new_count = 0
    next_id = max([int(k) for k in existing_data.keys() if k.isdigit()]) + 1
    
    for wiki_film in wiki_films:
        title_norm = wiki_film.get('title_norm')
        
        if title_norm not in matched_wiki_titles:
            # This is a new film from Wikipedia
            new_count += 1
            merged_films[str(next_id)] = {
                'title': wiki_film.get('title'),
                'wikipedia_source': wiki_film.get('wikipedia_title'),
                'directors': [wiki_film.get('director')] if wiki_film.get('director') else None,
                'producer': wiki_film.get('producer'),
                'writer': wiki_film.get('writer'),
                'cast': wiki_film.get('starring'),
                'release': wiki_film.get('release_date'),
                'year': wiki_film.get('year'),
                'runtime': wiki_film.get('runtime'),
                'country': wiki_film.get('country'),
                'language': wiki_film.get('language'),
                'budget': wiki_film.get('budget'),
                'cinematography': wiki_film.get('cinematography'),
                'music': wiki_film.get('music'),
                'distributor': wiki_film.get('distributor'),
                'based_on': wiki_film.get('based_on'),
                'overview': wiki_film.get('plot'),
                'categories': wiki_film.get('categories'),
                'source': 'wikipedia'
            }
            next_id += 1
    
    # Save results
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(merged_films, f, indent=2, ensure_ascii=False)
    
    total_time = time.time() - start_time
    print(f"\n{'='*80}")
    print(f"MERGE COMPLETE")
    print(f"{'='*80}")
    print(f"Total films:     {len(merged_films):,}")
    print(f"Matched:         {matched_count:,}")
    print(f"Updated:         {updated_count:,}")
    print(f"New from Wiki:   {new_count:,}")
    print(f"Time:            {total_time:.1f}s")
    print(f"Output:          {output_path}")
    print(f"{'='*80}\n")


def main():
    if len(sys.argv) < 2:
        print("\nUsage:")
        print("  Extract: python spark_wiki_film_processor.py <wiki_dump.xml> [output.json]")
        print("  Merge:   python spark_wiki_film_processor.py --merge <wiki_films.json> <existing_films.json> [output.json]\n")
        sys.exit(1)
    
    # Set Python executable for Spark
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
    
    # Create Spark session
    spark = SparkSession.builder \
        .appName("Wikipedia Film Processor") \
        .config("spark.driver.memory", "8g") \
        .config("spark.executor.memory", "8g") \
        .config("spark.sql.shuffle.partitions", "200") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        if sys.argv[1] == '--merge':
            # Merge mode
            if len(sys.argv) < 4:
                print("Error: Merge requires wiki_films.json and existing_films.json")
                sys.exit(1)
            
            wiki_films_path = sys.argv[2]
            existing_films_path = sys.argv[3]
            output_path = sys.argv[4] if len(sys.argv) > 4 else 'films_merged.json'
            
            merge_film_data_spark(spark, wiki_films_path, existing_films_path, output_path)
        else:
            # Extract mode
            dump_path = sys.argv[1]
            output_path = sys.argv[2] if len(sys.argv) > 2 else 'wikipedia_films.json'
            
            if not os.path.exists(dump_path):
                print(f"Error: File not found: {dump_path}")
                sys.exit(1)
            
            process_wikipedia_dump_spark(spark, dump_path, output_path)
    
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
