import json

from kafka.serializer import Serializer


class StringKeySerializer(Serializer):

    def serialize(self, topic, headers, data):

        if data is None:
            return None

        return str(data).encode("utf-8")


class JsonValueSerializer(Serializer):

    def serialize(self, topic, headers, data):

        if data is None:
            return None

        return json.dumps(
            data,
            ensure_ascii=False,
            default=str
        ).encode("utf-8")