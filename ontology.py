import re
from rdflib import Graph, Literal, Namespace, RDF, XSD

EX = Namespace("http://www.semanticweb.org/nathalia/ontologies/2026/11/Camera-Ontology")

def load_protege_ontology(filepath: str) -> Graph:
    g = Graph()
    # rdfxml funciona bem para arquivos .owl padrão do Protégé; use format="turtle" se salvou em .ttl
    g.parse(filepath, format="xml")
    g.bind("ex", EX)
    return g


def slug(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "_", str(value))


#É necessário criar primeiro o modelo de ontologia no Protégé, exportar e depois carregar aqui no formato .owl ou .ttl
#A partir daí, a função add_event_instantes pode ser usada para adicionar instâncias RDF/OWL ao grafo carregado
#Aí com base nos eventos recebidos do Kafka. O grafo resultante será gravado no Neo4j
def add_event_instances(g: Graph, event: dict) -> Graph:
    cam_id = event.get("camera_id")
    timestamp_in = event.get("timestamp_in")
    people_count = event.get("people_in_camera")
    global_id = event.get("global_id")
    obj_class = (event.get("object_class") or "").strip()
    deepsort_info = event.get("deepsort") or {}
    speed = deepsort_info.get("speed_px_per_sec")

    # Os nomes das classes e propriedades (Camera, FrameObservation, observedBy etc.)
    # devem bater exatamente com os IRIs criados no Protégé
    cam_uri = EX[f"camera_{slug(cam_id)}"]
    g.add((cam_uri, RDF.type, EX.Camera))
    if cam_id is not None:
        g.add((cam_uri, EX.cameraId, Literal(str(cam_id), datatype=XSD.string)))

    obs_uri = EX[f"obs_{slug(cam_id)}_{slug(timestamp_in)}_{slug(global_id)}"]
    g.add((obs_uri, RDF.type, EX.FrameObservation))
    g.add((obs_uri, EX.observedBy, cam_uri))

    if timestamp_in is not None:
        g.add((obs_uri, EX.timestampIn, Literal(str(timestamp_in), datatype=XSD.string)))
    if people_count is not None:
        g.add((obs_uri, EX.peopleInCamera, Literal(int(people_count), datatype=XSD.integer)))
    if speed is not None:
        g.add((obs_uri, EX.speedPxPerSec, Literal(float(speed), datatype=XSD.float)))

    if global_id is not None:
        obj_uri = EX[f"obj_{slug(global_id)}"]
        obj_type = EX.Person if obj_class.lower() in {"person", "pessoa"} else EX.TrackedObject
        g.add((obj_uri, RDF.type, obj_type))
        g.add((obj_uri, EX.globalId, Literal(str(global_id), datatype=XSD.string)))
        g.add((obs_uri, EX.detectsObject, obj_uri))

    if obj_class:
        g.add((obs_uri, EX.objectClass, Literal(obj_class, datatype=XSD.string)))

    return g
