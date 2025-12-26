import weaviate
from weaviate import WeaviateClient
import os
from anthropic import Anthropic
from enum import Enum
from datetime import datetime, timezone
from collections.abc import Iterator
from datasets import load_dataset
from typing import Dict, Union, Literal, Optional


class CollectionName(str, Enum):
    """Enum for Weaviate collection names."""

    MOVIES = "Movies"


def connect_to_weaviate() -> WeaviateClient:
    
    load_dotenv = os.getenv("LOAD_DOTENV", "false").lower() == "true"
    if load_dotenv:
        from dotenv import load_dotenv

        load_dotenv()

        
    anthropic_key = os.getenv("ANTHROPIC_API_KEY")
    if anthropic_key is None:
        raise ValueError("You need a valid Anthropic api key for this application.")
    
    wcd_student_url = os.getenv("WCD_STUDENT_URL")
    wcd_student_key = os.getenv("WCD_STUDENT_KEY")

    if wcd_student_url is not None and wcd_student_key is not None:
        client = weaviate.connect_to_weaviate_cloud(
            cluster_url=wcd_student_url,
            auth_credentials=wcd_student_key,
            headers={
                "X-Anthropic-Api-Key": anthropic_key
            }
        )
    return client


def process_str_categorical(raw_string: Union[str, None]) -> Union[list[str], None]:
    if raw_string == None:
        processed_data = None
    else:
        processed_data = raw_string.split("-")
    return processed_data


def process_int_categorical(raw_string: Union[str, None]) -> Union[list[int], None]:
    if raw_string == None:
        processed_data = None
    else:
        processed_data = raw_string.split("-")
        processed_data = [int(i) for i in processed_data]
    return processed_data


def get_data_objects() -> Iterator[Dict[str, Union[datetime, str, int]]]:
    ds = load_dataset("wykonos/movies", streaming=True)["train"]
    for item in ds:
        if item["release_date"] == None:
            release_date = None
        else:
            release_date = datetime.strptime(item["release_date"], "%Y-%m-%d").replace(
                tzinfo=timezone.utc
            )

        yield {
            "title": item["title"],
            "overview": item["overview"],
            "genres": process_str_categorical(item["genres"]),
            "keywords": process_str_categorical(item["keywords"]),
            "credits": process_str_categorical(item["credits"]),
            "movie_id": item["id"],
            "budget": int(item["budget"]),
            "revenue": int(item["revenue"]),
            "vote_average": item["vote_average"],
            "release_date": release_date,
        }


def call_claude(prompt: str) -> str:

    client = Anthropic(api_key=os.environ.get("ANTHROPIC_API_KEY"))

    message = client.messages.create(
        max_tokens=1024,
        messages=[
            {
                "role": "user",
                "content": prompt,
            }
        ],
        model="claude-3-5-haiku-latest",
    )
    return message.content[0].text


def movie_occasion_to_query(occasion: str) -> str:

    prompt = f"""
    I would like to perform a vector search to find movies best matching this occasion

    ========== OCCASION INPUT FROM USER ==========
    {occasion}
    ========== END INPUT ==========

    What should my search string be?

    IMPORTANT: Only include the search string text in your response and nothing else.
    """
    return call_claude(prompt)
