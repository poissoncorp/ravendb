import commandBase = require("commands/commandBase");
import database = require("models/resources/database");
import endpoints = require("endpoints");
import i18nModule = require("common/i18n/i18n");

const t = i18nModule.createTranslator("studioCommands");

class migrateRavenDbDatabaseCommand extends commandBase {

    constructor(private db: database | string, private dto: Raven.Server.Smuggler.Migration.SingleDatabaseMigrationConfiguration) {
        super();
    }

    execute(): JQueryPromise<operationIdDto> {
        const url = endpoints.databases.smuggler.adminSmugglerMigrateRavendb;
        
        return this.post(url, JSON.stringify(this.dto), this.db)
            .fail((response: JQueryXHR) => this.reportError(t("migrateFailed"), response.responseText, response.statusText));
    }
}

export = migrateRavenDbDatabaseCommand; 
