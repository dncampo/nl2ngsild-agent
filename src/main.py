import configparser
import json
import os
import logging
import time
import csv
from plan_executor import PlanExecutor
from agent import Agent



def load_data_models(filepath):
    """Loads Smart Data Models from a JSON file."""
    logger = logging.getLogger(__name__)
    logger.info(f"Loading data models from: {filepath}")
    try:
        with open(os.path.join('data-models', 'user-context.jsonld'), 'r', encoding='utf-8') as f:
            data = json.load(f)
            logger.info(f"Successfully loaded data models from {filepath}")
            return data
    except FileNotFoundError:
        logger.error(f"Data models file not found at '{filepath}'")
        print(f"Error: Data models file not found at '{filepath}'")
        return None
    except json.JSONDecodeError:
        logger.error(f"Could not decode JSON from '{filepath}'")
        print(f"Error: Could not decode JSON from '{filepath}'")
        return None

def main():
    """
    Main function to run the FIWARE DAG Agent.
    """
    # Configure logging centrally for all modules
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(filename)s:%(lineno)d - %(message)s',
        handlers=[
            logging.FileHandler('ngsild_agent.log'),
            logging.StreamHandler()
        ]
    )
    logger = logging.getLogger(__name__)
    logger.info("Starting NGSI-LD Agent")

    config = configparser.ConfigParser()
    config.read('config.ini')
    openai_api_key = config.get('openai', 'api_key')
    fiware_host = config.get('fiware', 'host')
    fiware_port = config.getint('fiware', 'port')
    experiment_ts = int(time.time())  # epoch in seconds

    if 'YOUR_OPENAI_API_KEY' in openai_api_key:
        print("ERROR: Please update 'config.ini' with your OpenAI API key.")
        return
    logger.info(f"Configuration loaded - FIWARE host: {fiware_host}, port: {fiware_port}")

    # 1. Load external resources
    data_models = load_data_models('data_models.json')
    if not data_models:
        logging.error("Failed to load data models. Exiting.")
        print("Failed to load data models. Exiting.")
        return

    # 2. Read user tasks in the tasks file and create output files
    try:
        user_task_path = os.path.join('tasks', 'user_task.txt')
        logger.info(f"Attempting to read user task from '{user_task_path}'")
        with open(user_task_path, 'r') as f:
            user_tasks = [line for line in f.readlines() if not line.strip().startswith('#')]

    except FileNotFoundError:
        user_tasks = ""

    if not user_tasks:
        logger.info("No user task found in file. Waiting for user input.")
        user_tasks = input("Please enter your task: ")

    logger.info(f"Tasks file read: {len(user_tasks)} tasks")

    # 3. Send one task by one to the agent to solve them
    responses = []
    id = 0
    CB_params = {
        "fiware_host": config.get('fiware', 'host'),
        "fiware_port": config.getint('fiware', 'port'),
        "data_models": data_models
    }
    for task in user_tasks:
        id = id + 1
        agent = Agent(openai_api_key, CB_params, task)
        logger.info(f"User task read from file: {task}")
        agent.send_message_to_llm(task)
        llm_final_response = agent.get_final_response()
        response = {
            "id": id,
            "task": task,
            "llm_final_response": llm_final_response
        }
        responses.append(response)

    # 4. write down the responses in a file
    responses_file =  os.path.join('tasks', f'responses_{experiment_ts}.csv')
    with open(responses_file, 'w') as f:
        writer = csv.writer(f)
        writer.writerow(['id', 'task', 'llm_final_response'])
        for response in responses:
            logger.info(f"Response {response}")
            writer.writerow([response['id'], response['task'], response['llm_final_response']])

    logger.info("Execution completed")


if __name__ == "__main__":
    main()
