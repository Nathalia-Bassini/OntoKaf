from rdflib import RDF
from ontology import EX, add_event_instances, load_protege_ontology

if __name__ == "__main__":
    grafo = load_protege_ontology("camera_ontology.owl")

    eventos_teste = [
        {
            "camera_id": "cam_01",
            "timestamp_in": "2026-12-14T08:13:00",
            "people_in_camera": 2,
            "global_id": "trk_15",
            "object_class": "person",
            "deepsort": {"speed_px_per_sec": 12.4},
        },
        {
            "camera_id": "cam_01",
            "timestamp_in": "2026-12-14T08:13:01",
            "people_in_camera": 2,
            "global_id": "trk_99",
            "object_class": "backpack",
            "deepsort": {"speed_px_per_sec": 0.0},
        },
    ]

    for ev in eventos_teste:
        add_event_instances(grafo, ev)

    pessoas = list(grafo.subjects(RDF.type, EX.Person))
    print("Pessoas encontradas:", len(pessoas))
    for p in pessoas:
        print(" ->", p)