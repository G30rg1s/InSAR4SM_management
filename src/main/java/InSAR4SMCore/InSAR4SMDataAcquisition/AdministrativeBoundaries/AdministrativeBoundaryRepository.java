package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface AdministrativeBoundaryRepository
        extends JpaRepository<AdministrativeBoundaryEntity, Long> {

    List<AdministrativeBoundaryEntity>
    findByCountryCodeAndParentIdIsNullOrderByNameAsc(
            String countryCode
    );

    List<AdministrativeBoundaryEntity>
    findByCountryCodeAndParentIdOrderByNameAsc(
            String countryCode,
            Long parentId
    );

    List<AdministrativeBoundaryEntity>
    findByCountryCodeAndAdminLevelOrderByNameAsc(
            String countryCode,
            Integer adminLevel
    );

    List<AdministrativeBoundaryEntity>
    findByCountryCodeAndMunicipalityTrueOrderByNameAsc(
            String countryCode
    );

    Optional<AdministrativeBoundaryEntity>
    findBySourceAndSourceIdAndCountryCode(
            String source,
            String sourceId,
            String countryCode
    );

    boolean existsBySourceAndSourceIdAndCountryCode(
            String source,
            String sourceId,
            String countryCode
    );

    boolean existsByCountryCode(
            String countryCode
    );

    long countByCountryCode(
            String countryCode
    );

    long countByCountryCodeAndMunicipalityTrue(
            String countryCode
    );
}