# LeadNeuron Profile Processing

The LeadNeuron Processing dag is the dag that produce the Rhetorik Neuron360 profiles.

The dag is named `ln_profile_processing`.

## Adding a new sources

To add a new source, one's needs to add the source to the configuration of the dag `ln_profile_processing`.

The schema of the configuration can be found in the file [Leadneuron Profile Config Schema](./../src/airflow/dags/rhetorik/config/leadneuron_profile.py) with all definition of what fields should be provided for a new source.

Once a source has been added, the rep_id and assembly dbt job need to be updated to take the new source into consideration.

Please refer to the respective operations in the rhetorik-datalake repository.
