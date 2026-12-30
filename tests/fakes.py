"""BigQuery fakes shared by the pandas and local orchestrator tests."""


class FakeJob:
    def __init__(self, job_id):
        self.job_id = job_id
        self.waited = False

    def result(self):
        self.waited = True


class FakeBigQuery:
    def __init__(self, project="proj", location=None, conflict=False):
        self.project = project
        self.location = location
        self.conflict = conflict
        self.jobs, self.created, self.updated = [], [], []

    def create_job(self, configuration):
        self.jobs.append(configuration)
        return FakeJob(f"job_{len(self.jobs)}")

    def create_table(self, table):
        if self.conflict:
            from google.api_core.exceptions import Conflict

            raise Conflict("exists")
        self.created.append(table)

    def update_table(self, table, fields):
        self.updated.append((table, fields))
