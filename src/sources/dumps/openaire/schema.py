"""
The fields of the OpenAIRE dump (2026-06-05) and their DuckDB types, one dict per raw table.

loader.py loads with these columns and first compares their names with the files.
"""

ORGANIZATION = {
    "alternativeNames": "VARCHAR[]",
    "country": 'STRUCT(code VARCHAR, "label" VARCHAR)',
    "id": "VARCHAR",
    "legalName": "VARCHAR",
    "legalShortName": "VARCHAR",
    "pids": 'STRUCT(scheme VARCHAR, "value" VARCHAR)[]',
    "websiteUrl": "VARCHAR",
}

PROJECT = {
    "acronym": "VARCHAR",
    "callIdentifier": "VARCHAR",
    "code": "VARCHAR",
    "endDate": "DATE",
    "fundings": """STRUCT(
        fundingStream STRUCT(description VARCHAR, id VARCHAR),
        jurisdiction VARCHAR,
        "name" VARCHAR,
        shortName VARCHAR
    )[]""",
    "granted": "STRUCT(currency VARCHAR, fundedAmount DOUBLE, totalCost DOUBLE)",
    "h2020Programmes": "STRUCT(code VARCHAR, description VARCHAR)[]",
    "id": "VARCHAR",
    "indicators": """STRUCT(
        citationImpact JSON,
        usageCounts STRUCT(downloads BIGINT, "views" BIGINT)
    )""",
    "keywords": "VARCHAR",
    "openAccessMandateForDataset": "BOOLEAN",
    "openAccessMandateForPublications": "BOOLEAN",
    "pids": 'STRUCT(scheme VARCHAR, "value" VARCHAR)[]',
    "startDate": "DATE",
    "subjects": "VARCHAR[]",
    "summary": "VARCHAR",
    "title": "VARCHAR",
    "websiteUrl": "VARCHAR",
}

WORK = {
    "authors": """STRUCT(
        fullName VARCHAR,
        "name" VARCHAR,
        pid STRUCT(
            id STRUCT(scheme VARCHAR, "value" VARCHAR),
            provenance STRUCT(provenance VARCHAR, trust VARCHAR)
        ),
        rank BIGINT,
        surname VARCHAR
    )[]""",
    "bestAccessRight": 'STRUCT(code VARCHAR, "label" VARCHAR, scheme VARCHAR)',
    "container": """STRUCT(
        edition JSON,
        ep VARCHAR,
        iss VARCHAR,
        issnLinking VARCHAR,
        issnOnline VARCHAR,
        issnPrinted VARCHAR,
        "name" VARCHAR,
        sp VARCHAR,
        vol VARCHAR
    )""",
    "contributors": "VARCHAR[]",
    "countries": """STRUCT(
        code VARCHAR,
        "label" VARCHAR,
        provenance STRUCT(provenance VARCHAR, trust VARCHAR)
    )[]""",
    "dateOfCollection": "VARCHAR",
    "descriptions": "VARCHAR[]",
    "embargoEndDate": "VARCHAR",
    "formats": "VARCHAR[]",
    "id": "VARCHAR",
    "indicators": """STRUCT(
        citationImpact STRUCT(
            citationClass VARCHAR,
            citationCount DOUBLE,
            impulse DOUBLE,
            impulseClass VARCHAR,
            influence DOUBLE,
            influenceClass VARCHAR,
            popularity DOUBLE,
            popularityClass VARCHAR
        ),
        usageCounts STRUCT(downloads BIGINT, "views" BIGINT)
    )""",
    "instances": """STRUCT(
        accessRight STRUCT(code VARCHAR, "label" VARCHAR, openAccessRoute VARCHAR, scheme VARCHAR),
        alternateIdentifiers STRUCT(scheme VARCHAR, "value" VARCHAR)[],
        articleProcessingCharge STRUCT(amount VARCHAR, currency VARCHAR),
        license VARCHAR,
        pids STRUCT(scheme VARCHAR, "value" VARCHAR)[],
        publicationDate DATE,
        refereed VARCHAR,
        "type" VARCHAR,
        urls VARCHAR[]
    )[]""",
    "isGreen": "BOOLEAN",
    "isInDiamondJournal": "BOOLEAN",
    "language": 'STRUCT(code VARCHAR, "label" VARCHAR)',
    "lastUpdateTimeStamp": "BIGINT",
    "mainTitle": "VARCHAR",
    "openAccessColor": "VARCHAR",
    "originalIds": "VARCHAR[]",
    "pids": 'STRUCT(scheme VARCHAR, "value" VARCHAR)[]',
    "publicationDate": "DATE",
    "publiclyFunded": "BOOLEAN",
    "publisher": "VARCHAR",
    "sources": "VARCHAR[]",
    "subTitle": "VARCHAR",
    "subjects": """STRUCT(
        provenance STRUCT(provenance VARCHAR, trust VARCHAR),
        subject STRUCT(scheme VARCHAR, "value" VARCHAR)
    )[]""",
    "type": "VARCHAR",
}

# Every publication has these fields, but they are always null.
WORK_NOT_LOADED = [
    "codeRepositoryUrl",
    "contactGroups",
    "contactPeople",
    "coverages",
    "documentationUrls",
    "geoLocations",
    "programmingLanguage",
    "size",
    "tools",
    "version",
]

RELATION = {
    "provenance": "STRUCT(provenance VARCHAR, trust VARCHAR)",
    "relType": 'STRUCT("name" VARCHAR, "type" VARCHAR)',
    "source": "VARCHAR",
    "sourceType": "VARCHAR",
    "target": "VARCHAR",
    "targetType": "VARCHAR",
    "validated": "BOOLEAN",
    "validationDate": "DATE",
}

# All other empty fields are written as null. This one is left out, and only 0.3% of the relations have it.
RELATION_OPTIONAL = ["validationDate"]

# product_Cites/ has the fields of RELATION, only these two are loaded.
CITATION = {
    "source": "VARCHAR",
    "target": "VARCHAR",
}
