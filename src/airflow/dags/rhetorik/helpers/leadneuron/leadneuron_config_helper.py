from abc import ABC, abstractmethod


class LeadNeuronConfigurationProvider(ABC):
    @abstractmethod
    def get_configuration(self, config: dict) -> dict:
        pass

    @abstractmethod
    def get_group_id(self) -> str:
        pass
