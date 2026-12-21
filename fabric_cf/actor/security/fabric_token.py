from typing import Tuple, List
from fabric_cf.actor.core.common.constants import Constants


class TokenException(Exception):
    """
    Token exception
    """


class FabricToken:
    """
    Represents the Fabric Token issues by Credential Manager
    """
    def __init__(self, *, decoded_token: dict, token_hash: str):
        self.decoded_token = decoded_token
        self.hash = token_hash

    @property
    def token_hash(self):
        return self.hash

    @property
    def token(self):
        return self.decoded_token

    @property
    def uuid(self) -> str:
        return self.decoded_token.get(Constants.UUID)

    @property
    def subject(self) -> str:
        """
        Get subject
        @return subject
        """
        return self.decoded_token.get(Constants.CLAIMS_SUB)

    @property
    def email(self) -> str:
        """
        Get email
        @return email
        """
        return self.decoded_token.get(Constants.CLAIMS_EMAIL)

    @property
    def projects(self) -> list or None:
        """
        Get projects
        @return projects
        """
        return self.decoded_token.get(Constants.CLAIMS_PROJECTS)

    @property
    def actor(self) -> str or None:
        """
        Who presents the token: "agent" for an agent token, None for a user's own token
        """
        return self.decoded_token.get(Constants.CLAIMS_ACTOR)

    @property
    def is_agent(self) -> bool:
        return self.actor == Constants.ACTOR_AGENT

    @property
    def jti(self) -> str or None:
        return self.decoded_token.get(Constants.CLAIMS_JTI)

    @property
    def parent(self) -> str or None:
        """
        sha256 of the user's token an agent token was minted from
        """
        return self.decoded_token.get(Constants.CLAIMS_PARENT)

    @property
    def agent_slices(self) -> List[str]:
        """
        Slice scope of an agent token: "new" (slices this token creates) and/or slice ids, lower case.
        Empty when the claim is missing or malformed, so an agent token without a scope reaches no slice.
        """
        scope = self.decoded_token.get(Constants.CLAIMS_AGENT_SCOPE)
        if not isinstance(scope, dict):
            return []
        slices = scope.get(Constants.AGENT_SCOPE_SLICES)
        if not isinstance(slices, list):
            return []
        return [s.strip().lower() for s in slices if isinstance(s, str)]

    def __str__(self):
        return f"Token: {self.decoded_token}"

    @property
    def first_project(self) -> Tuple[str or None, str or None, str or None]:
        if self.projects is None or len(self.projects) == 0:
            return None, None, None

        return self.projects[0].get(Constants.UUID), self.projects[0].get(Constants.TAGS),\
               self.projects[0].get(Constants.NAME)
