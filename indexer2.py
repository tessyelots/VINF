#!/usr/bin/env python
import json
import sys
import os

import lucene

lucene.initVM(vmargs=['-Djava.awt.headless=true'])
print("JVM started successfully")

from java.nio.file import Paths
from org.apache.lucene.store import FSDirectory
from org.apache.lucene.analysis.en import EnglishAnalyzer
from org.apache.lucene.document import Document, Field, TextField, StringField, IntPoint, StoredField
from org.apache.lucene.index import IndexWriter, IndexWriterConfig, DirectoryReader
from org.apache.lucene.search import IndexSearcher
from org.apache.lucene.queryparser.classic import QueryParser


class FilmIndexer:
    """
    Film indexer with PyLucene
    
    Fields in index:
    - film_id (StringField): Unique film identifier, not analyzed
    - title (TextField): Film title, analyzed for full-text search
    - title_exact (StringField): Exact title for sorting/filtering
    - directors (TextField): Director names, analyzed, supports multiple values
    - cast (TextField): Actor names, analyzed, supports multiple values
    - year (IntPoint): Release year, for range queries
    - runtime (IntPoint): Duration in minutes, for range queries
    - genres (TextField): Film genres, analyzed
    - overview (TextField): Plot/description, analyzed for full-text search
    - country (TextField): Production country
    - language (TextField): Film language
    - budget (TextField): Budget information
    - categories (TextField): Wikipedia categories
    - source (StringField): Data source (tmdb, csfd, wikipedia)
    """
    
    def __init__(self, index_dir='film_index'):
        self.index_dir = index_dir
        self.analyzer = EnglishAnalyzer()  # Better for English text (stemming, stopwords)
        
    def create_index(self, films_json_path):
        """Create index from films JSON file"""
        print(f"\n{'='*80}")
        print(f"CREATING FILM INDEX WITH PYLUCENE")
        print(f"{'='*80}")
        print(f"Input:  {films_json_path}")
        print(f"Index:  {self.index_dir}")
        print(f"{'='*80}\n")
        
        # Load films data
        print("[1/3] Loading films data...")
        with open(films_json_path, 'r', encoding='utf-8') as f:
            films_data = json.load(f)
        print(f"  Loaded {len(films_data):,} films\n")
        
        # Create index directory
        print("[2/3] Creating index...")
        if not os.path.exists(self.index_dir):
            os.makedirs(self.index_dir)
        
        store = FSDirectory.open(Paths.get(self.index_dir))
        config = IndexWriterConfig(self.analyzer)
        config.setOpenMode(IndexWriterConfig.OpenMode.CREATE)
        writer = IndexWriter(store, config)
        
        # Index films
        indexed_count = 0
        skipped_count = 0
        
        for film_id, film_data in films_data.items():
            try:
                doc = self._create_document(film_id, film_data)
                if doc:
                    writer.addDocument(doc)
                    indexed_count += 1
                    
                    if indexed_count % 1000 == 0:
                        print(f"  Indexed {indexed_count:,} films...")
                else:
                    skipped_count += 1
            except Exception as e:
                print(f"  Warning: Failed to index film {film_id}: {e}")
                skipped_count += 1
        
        writer.commit()
        writer.close()
        
        print(f"\n[3/3] Index created successfully!")
        print(f"  Indexed: {indexed_count:,} films")
        print(f"  Skipped: {skipped_count:,} films")
        print(f"  Location: {self.index_dir}\n")
        print(f"{'='*80}\n")
        
        return indexed_count
    
    def _create_document(self, film_id, film_data):
        """Create Lucene document from film data"""
        doc = Document()
        
        # Film ID (not analyzed, exact match)
        doc.add(StringField('film_id', str(film_id), Field.Store.YES))
        
        # Title (analyzed for search, stored for display)
        title = film_data.get('title', '')
        if not title:
            return None  # Skip films without title
        doc.add(TextField('title', title, Field.Store.YES))
        doc.add(StringField('title_exact', title, Field.Store.YES))
        
        # Directors (analyzed, multiple values concatenated)
        directors = film_data.get('directors', []) or film_data.get('director', '')
        if isinstance(directors, list):
            directors_text = ' '.join(str(d) for d in directors if d)
        else:
            directors_text = str(directors) if directors else ''
        if directors_text:
            doc.add(TextField('directors', directors_text, Field.Store.YES))
        
        # Cast/Actors (analyzed, multiple values)
        cast = film_data.get('cast', []) or film_data.get('starring', [])
        if isinstance(cast, list):
            cast_text = ' '.join(str(c) for c in cast if c)
        else:
            cast_text = str(cast) if cast else ''
        if cast_text:
            doc.add(TextField('cast', cast_text, Field.Store.YES))
        
        # Year (numeric field for range queries)
        year = film_data.get('year')
        if year:
            try:
                year_int = int(year)
                doc.add(IntPoint('year', year_int))
                doc.add(StoredField('year', year_int))  # Store for display
            except (ValueError, TypeError):
                pass
        
        # Runtime (numeric field for range queries)
        runtime = film_data.get('runtime')
        if runtime:
            try:
                runtime_int = int(runtime)
                doc.add(IntPoint('runtime', runtime_int))
                doc.add(StoredField('runtime', runtime_int))
            except (ValueError, TypeError):
                pass
        
        # Genres
        genres = film_data.get('genres', [])
        if isinstance(genres, list):
            genres_text = ' '.join(str(g) for g in genres if g)
        else:
            genres_text = str(genres) if genres else ''
        if genres_text:
            doc.add(TextField('genres', genres_text, Field.Store.YES))
        
        # Overview/Plot (analyzed for full-text search)
        overview = film_data.get('overview', '') or film_data.get('plot', '')
        if overview:
            doc.add(TextField('overview', str(overview), Field.Store.YES))
        
        # Country
        country = film_data.get('country', '')
        if country:
            doc.add(TextField('country', str(country), Field.Store.YES))
        
        # Language
        language = film_data.get('language', '')
        if language:
            doc.add(TextField('language', str(language), Field.Store.YES))
        
        # Budget
        budget = film_data.get('budget', '')
        if budget:
            doc.add(TextField('budget', str(budget), Field.Store.YES))
        
        # Categories (Wikipedia)
        categories = film_data.get('categories', [])
        if isinstance(categories, list):
            categories_text = ' '.join(str(c) for c in categories if c)
        else:
            categories_text = str(categories) if categories else ''
        if categories_text:
            doc.add(TextField('categories', categories_text, Field.Store.YES))
        
        # Source
        source = film_data.get('source', 'unknown')
        doc.add(StringField('source', str(source), Field.Store.YES))
        
        return doc
    
    def search(self, query_text, max_results=10, search_fields=None):
        """
        Search the index with various query types
        
        Supported query formats:
        - Simple: "matrix" - searches in title, directors, cast, overview
        - Boolean: "matrix AND reloaded" or "matrix OR terminator"
        - Fuzzy: "matix~" - tolerates typos (edit distance)
        - Range: "year:[2000 TO 2010]" - year range
        - Field-specific: "directors:nolan" - search specific field
        """
        if search_fields is None:
            search_fields = ['title', 'directors', 'cast', 'overview']
        
        store = FSDirectory.open(Paths.get(self.index_dir))
        reader = DirectoryReader.open(store)
        searcher = IndexSearcher(reader)
        
        # Use QueryParser for single field, then search multiple fields
        # This is simpler and more reliable in PyLucene
        try:
            # Try to parse as multi-field query using static method
            from org.apache.lucene.queryparser.classic import QueryParser as QP
            
            # Create query for each field and combine with BooleanQuery
            from org.apache.lucene.search import BooleanQuery as BQ, BooleanClause
            
            builder = BQ.Builder()
            for field in search_fields:
                try:
                    parser = QP(field, self.analyzer)
                    field_query = parser.parse(query_text)
                    builder.add(field_query, BooleanClause.Occur.SHOULD)
                except:
                    pass
            
            query = builder.build()
            
        except Exception as e:
            # Fallback to simple single-field query
            parser = QueryParser('title', self.analyzer)
            query = parser.parse(query_text)
        
        # Execute search
        hits = searcher.search(query, max_results)
        
        results = []
        for i, score_doc in enumerate(hits.scoreDocs):
            # In PyLucene, use storedFields() instead of doc()
            doc = searcher.storedFields().document(score_doc.doc)
            result = {
                'rank': i + 1,
                'score': score_doc.score,
                'film_id': doc.get('film_id'),
                'title': doc.get('title'),
                'year': doc.get('year'),
                'directors': doc.get('directors'),
                'cast': doc.get('cast'),
                'genres': doc.get('genres'),
                'overview': doc.get('overview'),
                'source': doc.get('source')
            }
            results.append(result)
        
        reader.close()
        return results, hits.totalHits.value


def interactive_search(indexer):
    """Interactive terminal search interface"""
    print(f"\n{'='*80}")
    print(f"FILM SEARCH - Interactive Mode")
    print(f"{'='*80}")
    print(f"Query Examples:")
    print(f"  Simple:        matrix")
    print(f"  Boolean AND:   matrix AND reloaded")
    print(f"  Boolean OR:    matrix OR terminator")
    print(f"  Fuzzy:         matix~ (tolerates typos)")
    print(f"  Field-specific: directors:nolan")
    print(f"  Range:         year:[2000 TO 2010]")
    print(f"  Combined:      directors:nolan AND year:[2008 TO 2012]")
    print(f"\nType 'quit' to exit")
    print(f"{'='*80}\n")
    
    while True:
        try:
            query = input("Search> ").strip()
            
            if not query:
                continue
            
            if query.lower() in ['quit', 'exit', 'q']:
                print("Goodbye!")
                break
            
            # Perform search
            results, total_hits = indexer.search(query, max_results=20)
            
            print(f"\nFound {total_hits} results (showing top {len(results)}):\n")
            
            if not results:
                print("No results found.\n")
                continue
            
            for result in results:
                print(f"{result['rank']}. {result['title']}", end='')
                if result['year']:
                    print(f" ({result['year']})", end='')
                print(f" [Score: {result['score']:.2f}]")
                
                if result['directors']:
                    print(f"   Directors: {result['directors'][:100]}")
                if result['cast']:
                    print(f"   Cast: {result['cast'][:100]}")
                if result['genres']:
                    print(f"   Genres: {result['genres']}")
                if result['overview']:
                    overview_preview = result['overview'][:150] + "..." if len(result['overview']) > 150 else result['overview']
                    print(f"   Overview: {overview_preview}")
                print()
            
            print()
            
        except KeyboardInterrupt:
            print("\n\nGoodbye!")
            break
        except Exception as e:
            print(f"Error: {e}\n")


def main():
    # JVM is already initialized at module import
    
    if len(sys.argv) < 2:
        print("\nUsage:")
        print("  Index:  python indexer2.py <films.json>")
        print("  Search: python indexer2.py --search")
        print("\nExample:")
        print("  python indexer2.py films_merged_final.json")
        print("  python indexer2.py --search\n")
        sys.exit(1)
    
    indexer = FilmIndexer()
    
    if sys.argv[1] == '--search':
        # Search mode
        if not os.path.exists(indexer.index_dir):
            print(f"Error: Index not found at {indexer.index_dir}")
            print("Please create the index first by running:")
            print(f"  python indexer2.py films_merged_final.json\n")
            sys.exit(1)
        
        interactive_search(indexer)
    else:
        # Index creation mode
        films_json = sys.argv[1]
        if not os.path.exists(films_json):
            print(f"Error: File not found: {films_json}\n")
            sys.exit(1)
        
        indexer.create_index(films_json)
        
        print("Index created! You can now search with:")
        print(f"  python indexer2.py --search\n")


if __name__ == '__main__':
    main()
