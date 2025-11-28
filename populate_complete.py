import pandas as pd
import glob
from datetime import datetime
from typing import Iterator, Dict, Union
from weaviate import WeaviateClient
from weaviate.util import generate_uuid5
from weaviate.classes.config import Property, DataType, Configure
from tqdm import tqdm
from helpers import CollectionName, connect_to_weaviate
import datasets


def parse_data_object(data_row) -> Dict:
    # Process fields using helper functions - only extract what's needed for the simplified Movie model
    properties = data_row["properties"]
    processed_properties = {
        "movie_id": properties["movie_id"],
        "title": properties["title"],
        "overview": properties["overview"],
        "genres": None if properties["genres"] is None else list(properties["genres"]),
        "year": properties["year"],
        "popularity": properties["popularity"]
    }
    return {
        "properties": processed_properties,
        "vectors": data_row["vectors"]
    }


def create_movies_collection(client: WeaviateClient):
    """
    TODO: Implement this function to create the Movies collection in Weaviate

    This function should:
    1. Check if the collection already exists
    2. If not, create it with the proper schema
    3. Include vector configurations for text embeddings

    The collection should have these properties:
    - movie_id (INT)
    - title (TEXT)
    - overview (TEXT)
    - genres (TEXT_ARRAY)
    - year (INT)
    - popularity (NUMBER)

    Vector configurations:
    - Use the `text2vec_weaviate` model integration.
    - "default" vector: uses title and overview property
    - "genres" vector: uses genres property
    - Use the Snowflake/snowflake-arctic-embed-l-v2.0 model
    """

    if not client.collections.exists(CollectionName.MOVIES):
        # STUDENT TODO - implement the above
        # START_SOLUTION
        client.collections.create(
            name=CollectionName.MOVIES,
            properties=[
                Property(name="movie_id", data_type=DataType.INT),
                Property(name="title", data_type=DataType.TEXT),
                Property(name="overview", data_type=DataType.TEXT),
                Property(name="genres", data_type=DataType.TEXT_ARRAY),
                Property(name="year", data_type=DataType.INT),
                Property(name="popularity", data_type=DataType.NUMBER),
            ],
            vector_config=[
                Configure.Vectors.text2vec_weaviate(
                    name="default",
                    source_properties=["title", "overview"],
                    model="Snowflake/snowflake-arctic-embed-l-v2.0",
                ),
                Configure.Vectors.text2vec_weaviate(
                    name="genres",
                    source_properties=["genres"],
                    model="Snowflake/snowflake-arctic-embed-l-v2.0",
                ),
            ],
        )
        # END_SOLUTION
    else:
        raise RuntimeError(
            "Collection 'Movies' already exists! "
            "If you like to re-build the collection, create and run a separate script to delete the existing collection. "
            "\n\nTo delete a collection, run: client.collections.delete(<collection_name>)"
        )


def ingest_movies_data(client: WeaviateClient, max_objects=20000):
    """
    TODO: Implement this function to ingest movie data into Weaviate

    This function should:
    1. Get the Movies collection
    2. Use batch operations to efficiently add objects
    3. Generate UUIDs for each movie
    4. Handle errors and show progress

    Hints:
    - Use client.collections.get() to get the collection
    - Use batch.fixed_size() for efficient ingestion
    - Use generate_uuid5() to create UUIDs
    - Use tqdm for progress tracking
    """

    # STUDENT TODO - Get the Movies collection
    # START_SOLUTION
    movies = client.collections.get(CollectionName.MOVIES)
    # END_SOLUTION

    dataset = datasets.load_dataset("weaviate/academy-wa180")["train"]
    print(f"Loading data from Hugging Face Hub...")

    # STUDENT TODO - Batch import with context manager, with fixed size & size 100
    # `with ... as batch`
    # START_SOLUTION
    with movies.batch.fixed_size(batch_size=200) as batch:
    # END_SOLUTION

        # Process each row in the dataset
        for data_row in tqdm(dataset):
            obj = parse_data_object(data_row)
            # STUDENT TODO - Add object to batch, and pass data from `obj`:
            # - Properties `obj["properties"]`
            # - UUID `uuid`
            # - Vectors `obj["vectors"]`
            uuid = generate_uuid5(obj)
            # START_SOLUTION
            batch.add_object(
                properties=obj["properties"],
                uuid=uuid,
                vector=obj["vectors"]
            )
            # END_SOLUTION

    # TODO - Handle any failed objects
    # Check if there are any failed objects, and display the first few if so
    # START_SOLUTION
    if len(movies.batch.failed_objects) > 0:
        print(f"Failed to add {len(movies.batch.failed_objects)} objects")
        for failed_obj in movies.batch.failed_objects[:3]:
            print(failed_obj)
    # END_SOLUTION

    # Print final count
    print(f"Successfully added {len(movies)} movies")


def main():
    """
    Main function to run the data ingestion process
    """
    print("🎬 Starting Movie Data Ingestion into Weaviate")
    print("=" * 50)

    try:
        # Connect to Weaviate
        print("🔌 Connecting to Weaviate...")
        with connect_to_weaviate() as client:
            print("✅ Connected successfully!")

            # Create the collection
            print("📚 Creating Movies collection...")
            create_movies_collection(client)
            print("✅ Collection ready!")

            # Ingest the data
            print("📥 Ingesting movie data...")
            ingest_movies_data(client)
            print("✅ Data ingestion complete!")

    except Exception as e:
        print(f"❌ Error: {str(e)}")
        print("💡 Check your Weaviate connection and try again")


if __name__ == "__main__":
    main()
