process.env.AWS_REGION = 'us-east-2';
process.env.ENV = 'QA';
process.env.SECRET_KEY = 'rds.ytm.qa.db';
process.env.ORETopic = 'QA_SCY_Railcar_OREID';
process.env.kafka_brokers = '[ "b-2.nonprodmskcluster.cdi5cg.c2.kafka.us-east-2.amazonaws.com:9096", "b-1.nonprodmskcluster.cdi5cg.c2.kafka.us-east-2.amazonaws.co:9096", "b-3.nonprodmskcluster.cdi5cg.c2.kafka.us-east-2.amazonaws.com:9096" ]';
process.env.kafka_mechanism='scram-sha-512';
process.env.kafka_username = 'railcarx';
process.env.kafka_password = 'rail$#carx';
var _tester = require('./index');

_tester.handler({
    "version": "0",
    "id": "12345678-1234-1234-1234-123456789012",
    "detail-type": "Scheduled Event",
    "source": "aws.events",
    "account": "123456789012",
    "time": "2023-01-01T00:00:00Z",
    "region": "us-east-1",
    "resources": ["arn:aws:events:us-east-1:123456789012:rule/my-rule"],
    "detail": {}
}).then((result) =>{
    console.log(result);
}).catch((err) => {
    console.log(err);
});