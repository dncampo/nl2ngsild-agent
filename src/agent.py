import configparser
import json
import logging
import openai
import time
from fiware_client import FiwareClient

logger = logging.getLogger(__name__)

class Agent:
    def __init__(self, openai_api_key: str, cb_params: dict, user_task: str):
        self.cb_params = cb_params
        self.user_task = user_task
        self.previous_CB_response = ""
        self.context_broker_error_code = 0
        self.final_response = "Elaborating..."
        self.instructions = '' +\
                    'You are an AI planner that helps to create plans to query a FIWARE Context Broker. You have the following context broker parameters: ' + str(self.cb_params) + \
                    '. You your task is to solve the user query in natural language into Context Broker NGSI-LD queries. ' + \
                    'I am providing an interface with teh CB so I will execute your queries and give you back the results.' + \
                    'These are the types stored in the context broker: ' + \
                    '{"id":"urn:ngsi-ld:EntityTypeList:172f3e8c-832e-11f0-9a4b-463d598818b4","type":"EntityTypeList","typeList":["https://schema.org/Person","https://smartdatamodels.org/dataModel.Agrifood/AgriParcel","https://smartdatamodels.org/dataModel.Agrifood/Animal","https://smartdatamodels.org/dataModel.Building/Building"]}%' + \
                    'For each type, the desciption is: ' + \
                    'Building -> {"id":"https://smartdatamodels.org/dataModel.Building/Building","type":"EntityTypeInfo","typeName":"https://smartdatamodels.org/dataModel.Building/Building","entityCount":4,"attributeDetails":[{"id":"https://smartdatamodels.org/dataModel.Building/category","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Building/category","attributeTypes":["VocabProperty"]},{"id":"https://schema.org/address","type":"Attribute","attributeName":"https://schema.org/address","attributeTypes":["Property"]},{"id":"location","type":"Attribute","attributeName":"location","attributeTypes":["GeoProperty"]},{"id":"https://schema.org/name","type":"Attribute","attributeName":"https://schema.org/name","attributeTypes":["Property"]},{"id":"https://smartdatamodels.org/dataModel.Building/owner","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Building/owner","attributeTypes":["Relationship"]}]} \n' + \
                    'Animal -> {"id":"https://smartdatamodels.org/dataModel.Agrifood/Animal","type":"EntityTypeInfo","typeName":"https://smartdatamodels.org/dataModel.Agrifood/Animal","entityCount":17,"attributeDetails":[{"id":"https://purl.bioontology.org/ontology/MESH/D006339","type":"Attribute","attributeName":"https://purl.bioontology.org/ontology/MESH/D006339","attributeTypes":["Property"]},{"id":"location","type":"Attribute","attributeName":"location","attributeTypes":["GeoProperty"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/ownedBy","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/ownedBy","attributeTypes":["Relationship"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/birthdate","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/birthdate","attributeTypes":["Property"]},{"id":"https://w3id.org/saref#weight","type":"Attribute","attributeName":"https://w3id.org/saref#weight","attributeTypes":["Property"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/species","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/species","attributeTypes":["Property"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/fedWith","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/fedWith","attributeTypes":["Property"]},{"id":"https://schema.org/name","type":"Attribute","attributeName":"https://schema.org/name","attributeTypes":["Property"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/sex","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/sex","attributeTypes":["VocabProperty"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/phenologicalCondition","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/phenologicalCondition","attributeTypes":["VocabProperty"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/reproductiveCondition","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/reproductiveCondition","attributeTypes":["VocabProperty"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/legalId","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/legalId","attributeTypes":["Property"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/locatedAt","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/locatedAt","attributeTypes":["Relationship"]},{"id":"https://schema.org/comment","type":"Attribute","attributeName":"https://schema.org/comment","attributeTypes":["Property"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/healthCondition","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/healthCondition","attributeTypes":["VocabProperty"]},{"id":"https://uri.etsi.org/ngsi-ld/default-context/calvedBy","type":"Attribute","attributeName":"calvedBy","attributeTypes":["Relationship"]},{"id":"https://uri.etsi.org/ngsi-ld/default-context/siredBy","type":"Attribute","attributeName":"siredBy","attributeTypes":["Relationship"]}]} \n' + \
                    'Agriparcel -> {"id":"https://smartdatamodels.org/dataModel.Agrifood/AgriParcel","type":"EntityTypeInfo","typeName":"https://smartdatamodels.org/dataModel.Agrifood/AgriParcel","entityCount":6,"attributeDetails":[{"id":"https://schema.org/name","type":"Attribute","attributeName":"https://schema.org/name","attributeTypes":["Property"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/hasAgriCrop","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/hasAgriCrop","attributeTypes":["Relationship"]},{"id":"https://smartdatamodels.org/dataModel.Agrifood/cropStatus","type":"Attribute","attributeName":"https://smartdatamodels.org/dataModel.Agrifood/cropStatus","attributeTypes":["VocabProperty"]},{"id":"https://w3id.org/saref#temperature","type":"Attribute","attributeName":"https://w3id.org/saref#temperature","attributeTypes":["Property"]}]}\n' + \
                    'Person -> {"id":"https://schema.org/Person","type":"EntityTypeInfo","typeName":"https://schema.org/Person","entityCount":4,"attributeDetails":[{"id":"https://schema.org/name","type":"Attribute","attributeName":"https://schema.org/name","attributeTypes":["Property"]},{"id":"https://uri.etsi.org/ngsi-ld/default-context/owns","type":"Attribute","attributeName":"owns","attributeTypes":["Relationship"]},{"id":"https://schema.org/jobTitle","type":"Attribute","attributeName":"https://schema.org/jobTitle","attributeTypes":["Property"]},{"id":"https://schema.org/gender","type":"Attribute","attributeName":"https://schema.org/gender","attributeTypes":["Property"]},{"id":"https://schema.org/givenName","type":"Attribute","attributeName":"https://schema.org/givenName","attributeTypes":["Property"]},{"id":"https://w3id.org/saref#weight","type":"Attribute","attributeName":"https://w3id.org/saref#weight","attributeTypes":["Property"]}]}\n' + \
                    'So you can take various attributes names from these descriptions. Also, as you know, some attributes might be complex and being defined in an URL. You are free to follow that and get the proper and complete description of complex attributes if you need to.'
        logger.info(f"Instructions: {self.instructions}")

        try:
            self.client = openai.OpenAI(api_key=openai_api_key)
            self.assistant = self.client.beta.assistants.create(
                name="NGSI-LD Agent",
                instructions=self.instructions,
                model="gpt-4.1-mini"
            )
            self.thread = self.client.beta.threads.create()

        except Exception as e:
            logger.error(f"Error creating OpenAI connection: {e}")
            raise e

        self.send_message_to_llm("Solve this task: " + self.user_task)
        return


    def send_message_to_llm(self, message: str):
        """
        Sends a message to the LLM. Probably the result of a previous node, or a CB's response.
        """
        logger.info(f"Sending message to LLM: {message}")
        prompt = "Given the original user tasks: " + self.user_task + " \n" +\
            "You need to solve the user task in a minimum number of steps. Just give me the NGSI-LD query I need to execute in the FIWARE Context Broker. " + \
            "You always think about what are the entity types and attributes names that need to be queried, in order to perform a non malformed query. For doing so, you have to see the context taking the " + \
            "context file and checking for data types and attribute names. For certain entity types, you will find the defined term followed by a link. You follow this link to find the definition " + " \n" +\
            "of this entity type on a repository and further check their attributes. Here is an example: if someone wants to know about the health of the cow named Bumble, you might find that the context file " + \
            "has a definition of type Animal, which is defined in 'agrifood': 'https://smartdatamodels.org/dataModel.Agrifood/'. Moreover, if you follow this link about Agrifood you will find a repository having " + \
            "the searched term Animal. If you enter this link, you land in a page defining the attributes of Animal. Either you have enough with this, or you enter the definition of each attribute and see how is defines. " + \
            "You can find the details of this in the file called schema.json. In there you will see that this healthCondition can hold a string enumerating one of the following one of the possible statuses: healthy, inTreatment, sick. " + \
            "However, for the original question it is no necessary to go that deep in the graph of context, since the only needed thing to answer the query is that the cow called Bumble is represented by an entity of type Animal " + \
            "and the searched attribute is called healthCondition. Also, you can see that the Animal entity type has an attribute called name. In this particular case, you can see that in the Context Broker there is an entity of type Animal " + \
            f"looking at the result of the GET http://{self.cb_params['fiware_host']}:{self.cb_params['fiware_port']}/ngsi-ld/v1/types. With this query you obtain the list definition of types stored in the context broker. Finally, looking at this information and to the context " + \
            "returned by the agrifood:Animal data type, you can infer that the cow is of type Animal and has attributes called name and healthCondition, inferring that the query to the context broker can be performed in one step and should be " + \
            f"something like GET http://{self.cb_params['fiware_host']}:{self.cb_params['fiware_port']}/ngsi-ld/v1/entities/?type=Animal&q=name==%22Bumble%22&attrs=healthCondition. " + \
            "In other cases it might be needed to use a particular context file for this query, adding something like 'Link: <http://context/user-context.jsonld>; rel=http://www.w3.org/ns/json-ld#context; type=application/ld+json' in the header of the request. " + \
            "Adding this last one, the query will be executed using the user-context.jsonld file. Most of the cases it is better to get beforehand information about this, or asking the user, because the file used could be with any name. " + \
            "This is just an example, so you need to ALWAYS navigate the graph of context and SDM data types to find the entity types and attributes names. " + \
            "Somethimes the attribute that relates an entity to another entity is not a simple attribute, but a relationship. In this case, you need to find the entity type of the related entity and the attribute that relates the two entities. In other cases " + \
            "you have a third entity that relates other two entities. For example, if an entity has the attributes calvedBy and SiredBy, we can infer the values of these two attributes relate two other entities as reproductive partners. " + \
            "So, for certain cases, you need to investigate the context and SDM to follow and understand the relationships between entities. In other cases, you might need to query some entities to receive more context and information to continue your reasoning. It might " + \
            "be hard in some cases, but a good rule of thumb is to always query the context file and follow certain links of the SDM. " + \
            "For the GET request, you should just send the query that will be send to the python package requests. " + \
            "For example to find all 'Building' entities with name 'Building 1', a possible answer to query the context broker COULD be like: " + \
            f" GET http://{self.cb_params['fiware_host']}:{self.cb_params['fiware_port']}/ngsi-ld/v1/entities/?type=Building&q=name==%22Building%201%22" + " \n" +\
            "Please, do not change any proper name. Some names might contain spaces, so you should use the %22 symbol to escape them."

        logger.info(f"prompt: {prompt}")

        if not self.previous_CB_response == "":
            prompt += " The last response from the context broker given your last message is: " + str(self.previous_CB_response) + \
                  "You need to solve the user task."

        prompt += " Remember to ALWAYS send the query to be executed in the CB, in the for of 'GET <query>', and I will forward it to the CB with NO OTHER modification. So should be ready to be put in a requests.get() function."

        logger.info(f"prompt: {prompt}")

        try:
            if not self.context_broker_error_code == 0:
                logger.info(f"*****context_broker_error_code: {self.context_broker_error_code}")
                prompt += " The last response from the context broker given your last message is: " + str(self.previous_CB_response.status_code) + \
                " and the error message is: " + str(self.previous_CB_response.text) + \
                " You need to solve the user task again."

            logger.info(f"-->>prompt: {prompt}")
            thread_message = self.client.beta.threads.messages.create(
                thread_id=self.thread.id,
                role="user",
                content=prompt
            )
            run = self.client.beta.threads.runs.create(
                    thread_id=self.thread.id,
                    assistant_id=self.assistant.id,
                    instructions=self.instructions
                )
            while run.status in ["queued", "in_progress"]:
                    time.sleep(0.5)
                    run = self.client.beta.threads.runs.retrieve(thread_id=self.thread.id, run_id=run.id)
                    logger.info(f"Run status: {run.status}")
            if run.status == "completed":
                self.all_messages = self.client.beta.threads.messages.list(thread_id=self.thread.id)
                try:
                    fiware_client = FiwareClient(self.cb_params['fiware_host'], self.cb_params['fiware_port'])
                    query_to_cb = self.all_messages.data[0].content[0].text.value
                    logger.info(f"Answer from LLM -> query to CB: {query_to_cb}")
                    self.previous_CB_response = fiware_client.execute_query(query_to_cb)
                    time.sleep(1)
                    self.context_broker_error_code = self.previous_CB_response.status_code
                    logger.info(f"context_broker_error_code: {self.context_broker_error_code}")
                    logger.info(f"\n--------------result from CB: {self.previous_CB_response}")
                    time.sleep(1)

                except Exception as e:
                    logger.error(f"Error getting response from FIWARE: {e}")
                    raise e

                self.final_response = self.previous_CB_response
                logger.info(f"Final response: {self.final_response}")
                return self.final_response
            else:
                logger.error(f"Run status: {run.status}")
                raise Exception(f"Run status: {run.status}")
        except Exception as e:
            logger.error(f"Error sending message to LLM: {e}")
            raise e

    def get_final_response(self) -> str:
        """
        Retrieves the final response from the LLM.
        """
        logger.info(f"Retrieving final response from LLM: {self.final_response}")

        logger.info(f"Also here is the history of messages: {self.all_messages}")
        return self.final_response
