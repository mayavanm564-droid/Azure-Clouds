import azure.functions as func
import azure.durable_functions as df
from azure.storage.blob import BlobServiceClient
import logging
import re
import os

# Define the Function App
app = df.DFApp(http_auth_level=func.AuthLevel.ANONYMOUS)

# ---------------------------------------------------------------------------
# 1. HTTP TRIGGER (Entry Point)
#    - You visit this URL to start the whole process.
# ---------------------------------------------------------------------------


@app.route(route="orchestrators/StartMapReduce")
@app.durable_client_input(client_name="client")
async def http_start(req: func.HttpRequest, client):
    instance_id = await client.start_new("MapReduceOrchestrator", None, None)
    logging.info(f"Started orchestration with ID = '{instance_id}'.")
    return client.create_check_status_response(req, instance_id)

# ---------------------------------------------------------------------------
# 2. MASTER ORCHESTRATOR (The Boss)
#    - Coordinates the steps: Get Data -> Map -> Shuffle -> Reduce
# ---------------------------------------------------------------------------


@app.orchestration_trigger(context_name="context")
def MapReduceOrchestrator(context: df.DurableOrchestrationContext):

    # STEP 1: Get Data from Azure Blob Storage
    # We look for a container named "mrinput"
    lines = yield context.call_activity("GetInputDataFn", "mrinput")

    # STEP 2: MAP (Fan-Out)
    # Run the 'Mapper' function in PARALLEL for every line of text
    map_tasks = []
    for line_tuple in lines:
        map_tasks.append(context.call_activity("Mapper", line_tuple))

    # Wait for all mappers to finish
    map_results = yield context.task_all(map_tasks)

    # STEP 3: SHUFFLE
    #  all "banana" counts together
    shuffled_data = yield context.call_activity("Shuffler", map_results)

    # STEP 4: REDUCE (Fan-Out)
    # Run 'Reducer' in PARALLEL for every unique word
    reduce_tasks = []
    for word, counts in shuffled_data.items():
        reduce_tasks.append(context.call_activity("Reducer", (word, counts)))

    # Wait for all reducers to finish
    final_results = yield context.task_all(reduce_tasks)

    # Done! Return the list of words and their total counts
    return dict(final_results)

# ---------------------------------------------------------------------------
# 3. ACTIVITY: GetInputDataFn
#    - Connects to Azure Blob Storage and downloads the text files
# ---------------------------------------------------------------------------


@app.activity_trigger(input_name="containerName")
def GetInputDataFn(containerName: str):
    # Get connection string from local.settings.json
    connect_str = os.environ["MY_BLOB_CONNECTION_STRING"]

    try:
        blob_service_client = BlobServiceClient.from_connection_string(
            connect_str)
        container_client = blob_service_client.get_container_client(
            containerName)

        all_lines = []
        line_counter = 0

        # Loop through every file in the container
        blob_list = container_client.list_blobs()
        for blob in blob_list:
            blob_client = container_client.get_blob_client(blob)
            download_stream = blob_client.download_blob()
            content = download_stream.readall().decode('utf-8')

            # Split file into lines
            for line in content.splitlines():
                if line.strip():  # Ignore empty lines
                    all_lines.append((line_counter, line))
                    line_counter += 1

        return all_lines
    except Exception as e:
        return [(-1, f"Error reading blob: {str(e)}")]

# ---------------------------------------------------------------------------
# 4. ACTIVITY: Mapper
#    - Turns "Hello World" into [("hello", 1), ("world", 1)]
# ---------------------------------------------------------------------------


@app.activity_trigger(input_name="inputPair")
def Mapper(inputPair: tuple):
    line_id, line_text = inputPair

    # Find words using Regex (removes punctuation)
    words = re.findall(r'\w+', line_text.lower())

    mapped_output = []
    for word in words:
        mapped_output.append((word, 1))

    return mapped_output

# ---------------------------------------------------------------------------
# 5. ACTIVITY: Shuffler
#    - Groups results by word
# ---------------------------------------------------------------------------


@app.activity_trigger(input_name="mapperResults")
def Shuffler(mapperResults: list):
    shuffled = {}

    # mapperResults is a list of lists: [[(word, 1)], [(word, 1)]...]
    for sublist in mapperResults:
        for word, count in sublist:
            if word not in shuffled:
                shuffled[word] = []
            shuffled[word].append(count)

    return shuffled

# ---------------------------------------------------------------------------
# 6. ACTIVITY: Reducer
#    - Sums up the counts: ("apple", [1, 1, 1]) -> ("apple", 3)
# ---------------------------------------------------------------------------


@app.activity_trigger(input_name="shuffledPair")
def Reducer(shuffledPair: tuple):
    word, counts = shuffledPair
    return (word, sum(counts))
