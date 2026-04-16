
/*
 * -------------------------------------------------------------
 * File: CORE Init Lambda Handler
 * Author: YTM Intern Team
 * Created by: Yogalakshmi P 
 * Created On: 2026-03-12
 * Description: Executes CORE/ORE outage processing, persistence, and notifications.
 * -------------------------------------------------------------
 */

const { Sequelize, QueryTypes } = require("sequelize");
const { SecretsManagerClient, GetSecretValueCommand } = require("@aws-sdk/client-secrets-manager");
const PDFDocument = require("pdfkit");
const { SES } = require("aws-sdk");
const { Kafka, Partitioners } = require("kafkajs");



let sequelize = null;

const Region = process.env.AWS_REGION;
const ENV = process.env.ENV;
const SECRET_KEY = process.env.SECRET_KEY;
const ses = new SES({ region: Region });


/* ------------------- Lambda Entry Handler ------------------- */
exports.handler = async (event, context) => {
    
    //Create db connection using Sequelize and credentials from Secrets Manager
    try {
        console.log(event);

        if (!sequelize) {
            sequelize = await loadSequelize(SECRET_KEY);
        } else {
            sequelize.connectionManager.initPools();
            if (sequelize.connectionManager.hasOwnProperty("getConnection")) {
                delete sequelize.connectionManager.getConnection;
            }
        }

        console.log("Executing stored procedure");

        console.log("Creating CORE run control ID");
        
        const [result, coreId] = await Promise.all([
            sequelize.query('EXEC OutageMissingRailCarData', { type: QueryTypes.SELECT }),
            createCORERunControl(sequelize)
            
        ]);


        console.log("Query executed successfully");
        
        console.log(result);
        
        console.log(`CORE run control record created with COREID: ${coreId}`);

        // Create ORE run control rows from stored procedure result.

        console.log("Creating ORE run control ID");

        await createORERunControl(sequelize, coreId ,result);

        console.log("Updating CORE run control counts");
        
        await updateCORERunControlCounts(sequelize, coreId);

        console.log("Updating ORE process run statuses");

        await UpdateProcessRunID(sequelize, coreId);

        console.log("Publishing ORE IDs to Kafka");

        await publishOREToKafka(sequelize, coreId);

        // Mail Without Outage Source Information to Distribution List

        //const mailResult = await sendMail(sequelize, coreId);

        await sequelize.connectionManager.close();

        console.log("Process completed successfully");

        return {
            status: "Process completed successfully",
            coreId: coreId,
            
        };
    } catch (err) {
        console.log("ERROR:", err);
        throw err; // Throw the actual error, not a generic message
    }
};

/* ------------------- Database Connection Helpers ------------------- */
async function loadSequelize(SECRET_KEY) {
    console.log(SECRET_KEY);

    var creds = await getDBCredentials(SECRET_KEY);
    var secret = JSON.parse(creds.SecretString);

    console.log(secret);

    sequelize = new Sequelize(secret.dbname, secret.username, secret.password, {
        host: secret.host,
        dialect: 'mssql',
        // dialectOptions: {
        //     options: {
        //         autoCommit: true,
        //         encrypt: true,
        //         trustServerCertificate: false
        //     }
        // },
        pool: {
            max: 5,  // Increase from 2 to handle concurrent operations
            min: 1,  // Keep at least 1 warm connection
            idle: 10000,  // Keep idle connections for 10 seconds before eviction
            acquire: 30000,  // Increase timeout to 30 seconds
            evict: 60000,  // Evict idle connections after 60 seconds
            handleDisconnects: true
        }
    });

    await sequelize.authenticate();
    return sequelize;
}


/* ------------------- Secrets Manager Helpers ------------------- */
function getDBCredentials(secretName) {
    try {
        const _secretsMgrClient = new SecretsManagerClient({ region: Region });
        return _secretsMgrClient.send(
            new GetSecretValueCommand({
                SecretId: secretName,
                VersionStage: "AWSCURRENT",
            })
        );
    } catch (e) {
        throw new Error('Bad Request, secret credentials not configured.');
    }
}

/* ------------------- Process Run Control Helpers ------------------- */
async function createProcessRunControl(sequelize , { ProcessID, CreatedBy }) {
    
    // Insert one row in YTM_ProcessRunControl and return ProcessRunID.

    const result = await sequelize.query("SELECT NEWID() AS ProcessRunID", {
        type: QueryTypes.SELECT
    });

    const ProcessRunID = result[0].ProcessRunID;
    const Status = Number(ProcessID) === 1 ? 'RUNNING' : 'QUEUED';
    const EndDTTM = null;
    const ElaspedTime = null;
    const LogLevelOverride = 'INFO';
    const RunParams = null;
    const Error = null;
    const StackTrace = null;
    const Active = 1;

    const query = `
        INSERT INTO YTM_ProcessRunControl
        (ProcessRunID, ProcessID, Status, QueuedDTTM, StartDTTM, EndDTTM, ElaspedTime, LogLevelOverride,
         RunParams, Error, StackTrace, Active , CreatedBy)
        VALUES (
            :ProcessRunID, :ProcessID, :Status, GETDATE(), GETDATE(), :EndDTTM, :ElaspedTime, :LogLevelOverride,
            :RunParams, :Error, :StackTrace, :Active , :CreatedBy
        )
    `;
    await sequelize.query(query, {
        replacements: {
            ProcessRunID,
            ProcessID,
            Status,
            EndDTTM,
            ElaspedTime,
            LogLevelOverride,
            RunParams,
            Error,
            StackTrace,
            Active,
            CreatedBy
        },
        type: QueryTypes.INSERT
    });

    return ProcessRunID;
}


/* ------------------- CORE Run Control Helpers ------------------- */
async function createCORERunControl(sequelize) {

    const runControlCore = await createProcessRunControl(sequelize, {
            ProcessID: 1,
            CreatedBy: 'svc_core_process'
    });

    const core_result = await sequelize.query("SELECT NEWID() AS COREID", {
        type: QueryTypes.SELECT
    });

    const COREID = core_result[0].COREID;

    // Counts are initialized to 0 and updated after ORE rows are created.
    const TotalRailcars = 0 ;
    const CarsWithoutOutage =0;
    const CarsWithoutSource = 0;
    const DocumentKey= null;
    const CreatedBy = "svc_core_process";
    
    const Active=1;
    const LastUpdateDateTime= null;
    const LastUpdatedBy=null;

     const query = `
        INSERT INTO YTM_CORE_ProcessRuns
        (COREID, ProcessRunID, TotalRailcars,CarsWithoutOutage,CarsWithoutSource,DocumentKey, CreatedDateTime, CreatedBy,
         Active,LastUpdateDateTime, LastUpdatedBy)
        VALUES (
            :COREID, :ProcessRunID, :TotalRailcars, :CarsWithoutOutage, :CarsWithoutSource, :DocumentKey, GETDATE(), :CreatedBy,
            :Active, :LastUpdateDateTime, :LastUpdatedBy
        )
    `;
    try {
        await sequelize.query(query, {
            replacements: {
                COREID,
                ProcessRunID : runControlCore,
                TotalRailcars,
                CarsWithoutOutage,
                CarsWithoutSource,
                DocumentKey,
                CreatedBy,
                Active,
                LastUpdateDateTime,
                LastUpdatedBy,
            },
            type: QueryTypes.INSERT
        });
    } catch (error) {
        console.log("createCORERunControl insert failed:", error?.parent?.message || error.message);
        throw error;
    }
    
    return COREID;

    
}

async function updateCORERunControlCounts(sequelize, coreId) {
    // Recompute CORE summary counters from ORE rows for this COREID.
    const countRows = await sequelize.query(
        `SELECT
            COUNT(1) AS TotalRailcars,
            COUNT(CASE WHEN ProcessRunID IS NOT NULL AND DataSourceID IS NOT NULL THEN 1 END) AS CarsWithoutOutage,
            COUNT(CASE WHEN DataSourceID IS NULL THEN 1 END) AS CarsWithoutSource
            FROM YTM_ORE_ProcessRuns
                WHERE COREID = :coreId`,
        {
            replacements: { coreId },
            type: QueryTypes.SELECT
        }
    );

    const counts = countRows[0] || {};

    await sequelize.query(
        `UPDATE YTM_CORE_ProcessRuns
         SET TotalRailcars = :TotalRailcars,
             CarsWithoutOutage = :CarsWithoutOutage,
             CarsWithoutSource = :CarsWithoutSource,
             LastUpdateDateTime = GETDATE(),
             LastUpdatedBy = :LastUpdatedBy
         WHERE COREID = :coreId`,
        {
            replacements: {
                coreId,
                TotalRailcars: Number(counts.TotalRailcars || 0),
                CarsWithoutOutage: Number(counts.CarsWithoutOutage || 0),
                CarsWithoutSource: Number(counts.CarsWithoutSource || 0),
                LastUpdatedBy: "svc_core_process"
            },
            type: QueryTypes.UPDATE
        }
    );
}

async function UpdateProcessRunID(sequelize, coreId) {
    await sequelize.query(
        `UPDATE prc
         SET prc.Status = 'RUNNING'
         FROM YTM_ProcessRunControl prc
         INNER JOIN YTM_ORE_ProcessRuns ore ON ore.ProcessRunID = prc.ProcessRunID
         WHERE ore.COREID = :coreId
           AND ore.ProcessRunID IS NOT NULL
           AND ore.DataSourceID IS NULL`,
        {
            replacements: { coreId },
            type: QueryTypes.UPDATE
        }
    );
}


/* ------------------- Kafka Publisher ------------------- */

async function publishOREToKafka(sequelize, coreId) {
    const brokers = JSON.parse(process.env.kafka_brokers);
    const topic = (
        process.env.ORETopic 
    ).trim();
    const username = process.env.kafka_username;
    const password = process.env.kafka_password;
    const mechanism = (process.env.kafka_mechanism || 'scram-sha-512').toLowerCase();

    if (!topic) {
        throw new Error('Kafka topic is missing. Set ORETopic (or OREProducer/InboundTopic).');
    }

    const kafka = new Kafka({
        clientId: 'OREIDProcess',
        brokers,
        ssl: true,
        sasl: {
            mechanism,
            username,
            password
        }
    });

    const producer = kafka.producer({
        createPartitioner: Partitioners.LegacyPartitioner
    });

    await producer.connect();

    try {
        const oreRows = await sequelize.query(
            `SELECT OREID, ProcessRunID, DataSourceID
             FROM YTM_ORE_ProcessRuns
             WHERE COREID = :coreId
               AND ProcessRunID IS NOT NULL
               AND DataSourceID IS NOT NULL`,
            {
                replacements: { coreId },
                type: QueryTypes.SELECT
            }
        );

        if (oreRows.length === 0) {
            console.log(`No qualifying ORE rows to publish for COREID ${coreId}`);
            return;
        }

        const messages = oreRows.map((row) => ({
            key: row.OREID,
            value: JSON.stringify({
                OREID: row.OREID,
                COREID: coreId,
                ProcessRunID: row.ProcessRunID,
                DataSourceID: row.DataSourceID
            })
        }));

        await producer.send({ topic, messages });

        console.log(`Published ${messages.length} ORE message(s) to topic ${topic}`);
    } finally {
        await producer.disconnect();
    }
}


/* ------------------- ORE Run Control Helpers ------------------- */

async function createORERunControl(sequelize, CoreId, result) {
    // Preload active CarInitial -> DataSourceID mappings from the DB view.
    const mappingRows = await sequelize.query(
        `SELECT CarInitial, CarMarkID, DatasourceID FROM v_ActiveCarInitialDataSource`,
        { type: QueryTypes.SELECT }
    );

    const carInitialMap = new Map();
    for (const m of mappingRows) {
        if (!carInitialMap.has(m.CarInitial)) {
            carInitialMap.set(m.CarInitial, []);
        }

        carInitialMap.get(m.CarInitial).push({
            CarMarkID: m.CarMarkID,
            DatasourceID: m.DatasourceID
        });
    }

    let insertedData = 0 ;

    const isDuplicateKeyError = (error) => {
        const sqlServerErrorNumber = error?.original?.number || error?.parent?.number;
        return sqlServerErrorNumber === 2627 || sqlServerErrorNumber === 2601;
    };

    for (const row of result) {
        let DataSourceID = null;
        let ProcessRunID = null;

        if (insertedData >= 10){
            break;
        }
        

        const possibleSources = carInitialMap.get(row.CarInitial) || [];
        console.log(`CarInitial ${row.CarInitial} possible sources:`, possibleSources);

        if (possibleSources.length > 0) {
            const sourceIds = [...new Set(
                possibleSources
                    .map((source) => Number(source.DatasourceID))
                    .filter((sourceId) => Number.isFinite(sourceId))
            )];

            if (sourceIds.length > 0) {
                DataSourceID = JSON.stringify(sourceIds);
            }
        }

        ProcessRunID = await createProcessRunControl(sequelize, {
                    ProcessID: 2,
                    CreatedBy: 'svc_ore_process'
                });

        const OREIDResult = await sequelize.query(
            "SELECT NEWID() AS OREID", { type: QueryTypes.SELECT }
        );
        const OREID = OREIDResult[0].OREID;

        const now = new Date().toISOString().replace('T', ' ').substring(0, 19);

        try {
            await sequelize.query(
                `INSERT INTO YTM_ORE_ProcessRuns (
                    OREID, COREID, ProcessRunID, FacilityID, FacilityName, AssetID,
                    DataSourceID, OutageData, CreatedDateTime, CreatedBy, Active,
                    LastUpdateDateTime, LastUpdatedBy, CarInitial, CarNumber
                ) VALUES (
                    :OREID, :COREID, :ProcessRunID, :FacilityID, :FacilityName, :AssetID,
                    :DataSourceID, :OutageData, :CreatedDateTime, :CreatedBy, :Active,
                    :LastUpdateDateTime, :LastUpdatedBy, :CarInitial, :CarNumber
                )`,
                {
                    replacements: {
                        OREID,
                        COREID: CoreId,
                        ProcessRunID,
                        FacilityID: row.FacilityID || null,
                        FacilityName: row.FacilityName || null,
                        AssetID: row.AssetID || null,
                        DataSourceID,
                        OutageData: 0,
                        CreatedDateTime: now,
                        CreatedBy: 'svc_ore_process',
                        Active: 1,
                        LastUpdateDateTime: null,
                        LastUpdatedBy: null,
                        CarInitial: row.CarInitial,
                        CarNumber: row.CarNumber
                    },
                    type: QueryTypes.INSERT
                }
            );

            insertedData++;
        } catch (error) {
            if (isDuplicateKeyError(error)) {
                console.log(`Skipping duplicate ORE row for COREID ${CoreId}, CarInitial ${row.CarInitial}, CarNumber ${row.CarNumber}`);
                continue;
            }

            throw error;
        }
    }
}

/* ------------------- Email MIME Builders ------------------- */
function buildRawEmail(to, subject, body, pdfBuffer, fileName) {
    const boundary = `Boundary_${Date.now()}`;
    return [
        `From: ${process.env.FromEmail || "yogalakshmi.p@kaleris.com"}`,
        `To: ${to}`,
        `Subject: ${subject}`,
        "MIME-Version: 1.0",
        `Content-Type: multipart/mixed; boundary=\"${boundary}\"`,
        "",
        `--${boundary}`,
        "Content-Type: text/plain; charset=\"UTF-8\"",
        "",
        body,
        "",
        `--${boundary}`,
        `Content-Type: application/pdf; name=\"${fileName}\"`,
        "Content-Transfer-Encoding: base64",
        `Content-Disposition: attachment; filename=\"${fileName}\"`,
        "",
        pdfBuffer.toString("base64"),
        "",
        `--${boundary}--`
    ].join("\r\n");
}

/* ------------------- PDF / Layout Helpers ------------------- */
async function buildOutageMissingPdf(cars) {
    return new Promise((resolve, reject) => {
        const doc = new PDFDocument({ margin: 36 });
        const chunks = [];

        doc.on("data", (chunk) => chunks.push(chunk));
        doc.on("end", () => resolve(Buffer.concat(chunks)));
        doc.on("error", reject);

        doc.fontSize(14).text("These car marks do not have outage source information:", { underline: true });
        doc.moveDown();
        doc.fontSize(10).text("CarInitial | CarNumber | FacilityName | FacilityId | AssetId");

        cars.forEach((row) => {
            const carInitial = row.Carinitial || row.CarInitial || "";
            const carNumber = row.CarNumber || "";
            const facilityName = row.FacilityName || "";
            const facilityId = row.FacilityId || row.FacilityID || "";
            const assetId = row.AssetId || row.AssetID || "";

            doc.text(`${carInitial} | ${carNumber} | ${facilityName} | ${facilityId} | ${assetId}`);
        });

        doc.end();
    });
}

/* ------------------- Notification Dispatch Helpers ------------------- */
async function sendMail(sequelize, coreId) {
    
    const carQuery = `
        SELECT CarInitial, CarNumber, FacilityName, FacilityID, AssetID
        FROM YTM_ORE_ProcessRuns
        WHERE COREID = :coreId AND DataSourceID IS NULL AND ProcessRunID IS NULL
    `;

    const recipientQuery = `
        SELECT dl.RecipientName AS name, dl.RecipientValue AS email
        FROM YTM_CORE_ProcessRuns cr
        INNER JOIN YTM_ProcessRunControl prc ON cr.ProcessRunID = prc.ProcessRunID
        INNER JOIN YTM_ProcessDefn pd ON prc.ProcessID = pd.ProcessID
        INNER JOIN YTM_DistrubutionListMembers dl ON pd.DistributionListID = dl.DistributionListID
        WHERE cr.CoreID = :coreId
    `;

    const [cars, recipients] = await Promise.all([
        sequelize.query(carQuery, {
            replacements: { coreId },
            type: QueryTypes.SELECT
        }),
        sequelize.query(recipientQuery, {
            replacements: { coreId },
            type: QueryTypes.SELECT,
        }),
    ]);

    if (!recipients.length) {
        throw new Error("No recipients found for the given CoreID.");
    }

    const pdfFileName = `OutageMissing_${coreId}.pdf`;
    const pdfBuffer = await buildOutageMissingPdf(cars);

    for (const recipient of recipients) {
        if (!recipient.email) {
            continue;
        }

        const subject = "Outage Missing Information";
        const textBody = `Hi ${recipient.name || "Team"},\n\nThese car marks do not have outage source information. Please see attached.`;
        const rawEmail = buildRawEmail(recipient.email, subject, textBody, pdfBuffer, pdfFileName);

        await ses.sendRawEmail({
            RawMessage: { Data: rawEmail },
        }).promise();
    }

    return {
        status: "Emails sent",
        recipients: recipients.map((r) => r.email).filter(Boolean),
        missingCarsCount: cars.length,
    };
}




